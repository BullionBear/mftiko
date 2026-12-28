package state

import (
	"context"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// Reader is the read side of the store. There is deliberately no exported way to get the client itself: writes go
// through Term (PROTOCOL §3.2 W2), or for the API server through APIWriter (E10-D042), so none can skip the fence or the
// scope.
type Reader interface {
	Get(ctx context.Context, key string, opts ...kv.OpOption) (*kv.GetResponse, error)
	// Changes and Changed are what Mirror is made of (kv.Client says how).
	Changes(ctx context.Context, key, end string, since int64) (*kv.Changes, error)
	Changed() <-chan struct{}
	// Done is closed once the Store is.
	Done() <-chan struct{}
}

// Store is this process's connection to the control plane's one store (PROTOCOL §3, E25-D002). It connects when it is
// first used. Safe for concurrent use.
type Store struct {
	topo Topology
	c    *kv.Client
}

// NewStore validates t and opens dsn, as the process's own role: an agent's is its instance name, the controller's is
// ControllerInstance, and the API server's owns the store (E25-D009). Nothing is dialled yet. log hears of the
// listener's failures; nil is nobody.
func NewStore(t Topology, dsn string, log *zerolog.Logger) (*Store, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	c, err := kv.Open(dsn, kv.Options{Log: log})
	if err != nil {
		return nil, err
	}
	return &Store{topo: t.clone(), c: c}, nil
}

// Topology returns a copy of the topology.
func (s *Store) Topology() Topology { return s.topo.clone() }

// Reader is the read side of the store.
func (s *Store) Reader() Reader { return reader{s.c} }

// Close closes the connections. Calls in flight and later ones return ErrStoreClosed. Idempotent.
func (s *Store) Close() { s.c.Close() }

// reader hides the client behind Reader, so a type assertion cannot recover it.
type reader struct{ c *kv.Client }

func (r reader) Get(ctx context.Context, key string, opts ...kv.OpOption) (*kv.GetResponse, error) {
	return r.c.Get(ctx, key, opts...)
}

func (r reader) Changes(ctx context.Context, key, end string, since int64) (*kv.Changes, error) {
	return r.c.Changes(ctx, key, end, since)
}

func (r reader) Changed() <-chan struct{} { return r.c.Changed() }

func (r reader) Done() <-chan struct{} { return r.c.Done() }
