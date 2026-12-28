package state

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// DialFunc opens a client to the store. Store calls it on first use, outside its lock and on a goroutine of its own, so
// it may wait for the store; it should give up within a bounded time (the dial timeout). A failed dial is not
// remembered: the next use dials again.
type DialFunc func(endpoints []string) (*clientv3.Client, error)

// DialTimeout bounds a dial: with credentials, connecting and authenticating.
const DialTimeout = 5 * time.Second

// DefaultDial is a dial without credentials, for a store with auth off: AuthDial with no user.
func DefaultDial(endpoints []string) (*clientv3.Client, error) { return AuthDial("", "")(endpoints) }

// AuthDial returns a dial that authenticates as user (E1-08, PROTOCOL §3.2 W1). Every process has a user of its own: an
// agent its instance name, the controller "controller", the API server "api" (AuthTable). The store issues tokens (JWT
// in production); the client authenticates when it is created, and again whenever the store rejects its token as
// expired or as older than the last change to users and roles. With no user it is a plain client. A user without a
// password, or a password without a user, is refused: clientv3 would otherwise not authenticate, and every request
// would fail as from an unknown user.
//
// The client has gRPC keepalive: a connection whose peer stops answering (a hung member, a dropped route) is closed
// within about 15s and reconnected, instead of being trusted forever. 10s is above etcd's default minimum ping
// interval (--grpc-keepalive-min-time, 5s).
func AuthDial(user, password string) DialFunc {
	return func(endpoints []string) (*clientv3.Client, error) {
		if (user == "") != (password == "") {
			return nil, errors.New("state: dial: a user needs a password, and a password a user")
		}
		c, err := clientv3.New(clientv3.Config{
			Endpoints:            endpoints,
			DialTimeout:          DialTimeout,
			DialKeepAliveTime:    10 * time.Second,
			DialKeepAliveTimeout: 5 * time.Second,
			Username:             user,
			Password:             password,
		})
		if err != nil {
			return nil, fmt.Errorf("state: dial: %w", err)
		}
		return c, nil
	}
}

// Reader is the read side of the store. There is deliberately no exported way to get a raw client or KV:
// writes go through Term (E1-05), or for the API server through APIWriter (E10-D042), so none can skip the writer
// condition or the scope.
type Reader interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan
	// Done is closed once the client is closed (Store.Close). A closed client fails Get only after its retries
	// and ends a watch without an error, so a long-running reader such as Mirror checks this instead.
	Done() <-chan struct{}
	// RequestProgress asks the watch stream that ctx's metadata selects for a progress notification: once every
	// watch on it has caught up, and none starts beyond the current revision, each receives that revision
	// (clientv3.Watcher.RequestProgress). Every watch on the stream gets the notification; Mirror gives each mirror
	// a stream of its own. With no stream for that metadata, clientv3 opens one that lasts until the client closes;
	// while the stream reconnects, the call waits for ctx.
	RequestProgress(ctx context.Context) error
}

// Store is this process's connection to the control plane's one store, dialled on first use (PROTOCOL §3, E25-D002).
// Safe for concurrent use.
type Store struct {
	topo Topology
	dial DialFunc

	mu      sync.Mutex
	cli     *clientv3.Client
	dialing *dialing // the dial in progress, if any
	closed  bool
}

// dialing is one dial in progress; done is closed when cli and err are set.
type dialing struct {
	done chan struct{}
	cli  *clientv3.Client
	err  error
}

// NewStore validates t. A nil dial is DefaultDial. Nothing is dialled yet.
func NewStore(t Topology, dial DialFunc) (*Store, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	if dial == nil {
		dial = DefaultDial
	}
	return &Store{topo: t.clone(), dial: dial}, nil
}

// Topology returns a copy of the topology.
func (s *Store) Topology() Topology { return s.topo.clone() }

// Reader is the read side of the store. The first use dials it. The caller waits for that dial as long as ctx allows; an
// unreachable store then fails the call, and the next one dials again.
func (s *Store) Reader(ctx context.Context) (Reader, error) {
	cli, err := s.client(ctx)
	if err != nil {
		return nil, err
	}
	return reader{cli}, nil
}

// Close closes the client, if it was dialled. Later calls return ErrStoreClosed; Close itself is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.cli == nil {
		return nil
	}
	if err := s.cli.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("state: close: %w", err)
	}
	return nil
}

// client is the raw client, dialled on first use. Only Term and APIWriter write through it. The dial runs on its own
// goroutine: a caller waits for it only as long as ctx allows, and every caller shares a dial in progress.
func (s *Store) client(ctx context.Context) (*clientv3.Client, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrStoreClosed
	}
	if s.cli != nil {
		defer s.mu.Unlock()
		return s.cli, nil
	}
	d := s.dialing
	if d == nil {
		d = &dialing{done: make(chan struct{})}
		s.dialing = d
		go s.dialStore(d)
	}
	s.mu.Unlock()
	select {
	case <-d.done:
		return d.cli, d.err
	case <-ctx.Done():
		return nil, fmt.Errorf("state: waiting for the dial: %w", ctx.Err())
	}
}

// dialStore dials and publishes the outcome: a client is kept unless Store closed meanwhile, an error is handed to the
// callers waiting now and then forgotten.
func (s *Store) dialStore(d *dialing) {
	cli, err := s.dial(slices.Clone(s.topo.Endpoints))
	if err == nil && cli == nil {
		err = errors.New("state: dial returned no client")
	}
	s.mu.Lock()
	s.dialing = nil
	switch {
	case err != nil:
	case s.closed:
		cli.Close()
		cli, err = nil, ErrStoreClosed
	default:
		s.cli = cli
	}
	s.mu.Unlock()
	d.cli, d.err = cli, err
	close(d.done)
}

// reader hides the client behind Reader, so a type assertion cannot recover it.
type reader struct{ c *clientv3.Client }

func (r reader) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	return r.c.Get(ctx, key, opts...)
}

func (r reader) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	return r.c.Watch(ctx, key, opts...)
}

func (r reader) Done() <-chan struct{} { return r.c.Ctx().Done() }

func (r reader) RequestProgress(ctx context.Context) error { return r.c.RequestProgress(ctx) }
