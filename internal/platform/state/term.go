package state

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// DefaultSessionTTL is the election session's TTL when TermOptions leaves it 0.
const DefaultSessionTTL = 15 * time.Second

const (
	epochAttempts  = 5               // epoch bumps tried before giving up (PROTOCOL §3.2 W2 step 2)
	cleanupTimeout = 5 * time.Second // resign and revoke after a failed Campaign
)

// TermOptions configure Campaign.
type TermOptions struct {
	ID         string        // this candidate, stored as the election value (e.g. host:pid); required
	SessionTTL time.Duration // election session TTL, rounded up to whole seconds; 0 = DefaultSessionTTL

	hooks *termHooks // tests only
}

// termHooks let tests act at points no real interleaving can be made to hit reliably. Nil outside tests.
type termHooks struct {
	// beforeEpochTxn runs between reading the epoch and the bump txn, attempt counting from 0.
	beforeEpochTxn func(t *Term, attempt int)
}

// Term is this process's tenure as the agent of one (plane, instance): the election it won, the epoch E it got, and the
// writer key it holds (PROTOCOL §3.2 W2). Every write goes through a Term and is conditioned on the writer key.
//
// A term ends once, for the first of: the keepalive deadline or the election session is lost (ErrSessionLost,
// E01-D013, E01-D014), a writer key shows a newer epoch (ErrSuperseded), or Close (ErrClosed). From then on Done
// is closed and every write returns Err without contacting etcd; in-flight calls are cancelled. An ended term
// never resumes: the agent exits and systemd restarts it, and the new process campaigns for a new epoch.
//
// Safe for concurrent use.
type Term struct {
	st        *Store
	plane     Plane
	inst      string
	epoch     int64
	writerRev int64 // R, the writer key's mod_revision after this term's put

	session  *concurrency.Session
	election *concurrency.Election
	hooks    *termHooks

	ctx    context.Context // cancelled when the term ends, to abort in-flight calls
	cancel context.CancelFunc
	done   chan struct{}

	mu  sync.Mutex
	err error // the first cause; set under mu before done is closed

	closeOnce sync.Once
	closeErr  error
}

// Campaign blocks until this process leads (plane, inst), then increments the persisted epoch, takes the writer key and
// returns the Term (PROTOCOL §3.2 W2 steps 1-3).
//
// ctx bounds the campaign only; the term outlives it. On error nothing is held: the candidacy is withdrawn and
// the session's lease revoked.
func Campaign(ctx context.Context, st *Store, p Plane, inst string, opt TermOptions) (*Term, error) {
	if !p.valid() {
		return nil, fmt.Errorf("%w: %q", ErrUnknownPlane, p)
	}
	if p == PlaneCtl && inst != ControllerInstance {
		return nil, fmt.Errorf("%w: %q", ErrNotController, inst)
	}
	if opt.ID == "" {
		return nil, fmt.Errorf("%w: ID is required", ErrBadOptions)
	}
	if opt.SessionTTL < 0 {
		return nil, fmt.Errorf("%w: negative SessionTTL %s", ErrBadOptions, opt.SessionTTL)
	}
	ttl := opt.SessionTTL
	if ttl == 0 {
		ttl = DefaultSessionTTL
	}
	secs := int64((ttl + time.Second - 1) / time.Second)
	if _, err := st.topo.RegionOf(inst); err != nil {
		return nil, err
	}
	cli, err := st.client(ctx)
	if err != nil {
		return nil, err
	}

	// Grant here rather than inside NewSession so that ctx can cancel it: the session itself must outlive ctx.
	lease, err := cli.Grant(ctx, secs)
	if err != nil {
		return nil, fmt.Errorf("state: campaign %s/%s: grant: %w", p, inst, err)
	}
	// E01-D013: before the first keepalive response, the deadline starts at this Grant response.
	grantAt := time.Now()
	sess, err := concurrency.NewSession(cli, concurrency.WithLease(lease.ID), concurrency.WithTTL(int(secs)))
	if err == nil && sess == nil {
		err = errors.New("no session")
	}
	if err != nil {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		cli.Revoke(rctx, lease.ID)
		cancel()
		return nil, fmt.Errorf("state: campaign %s/%s: session: %w", p, inst, err)
	}
	// E01-D012: a second KeepAlive on the same lease, only for response times. The client keeps one keepalive
	// loop per lease, so this does not send its own renewals, and it stops when the session's context does
	// (Orphan). The election stays on the session.
	ka, err := cli.KeepAlive(sess.Ctx(), lease.ID)
	if err == nil && ka == nil {
		err = errors.New("no keepalive")
	}
	if err != nil {
		sess.Orphan()
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		cli.Revoke(rctx, lease.ID)
		cancel()
		return nil, fmt.Errorf("state: campaign %s/%s: keepalive: %w", p, inst, err)
	}

	t := &Term{
		st: st, plane: p, inst: inst,
		session:  sess,
		election: concurrency.NewElection(sess, ElectionPrefix(p, inst)),
		hooks:    opt.hooks,
		done:     make(chan struct{}),
	}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	go t.watchSession(ka, grantAt, lease.TTL)

	if err := t.start(ctx, cli, opt.ID); err != nil {
		t.end(err)
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		t.Close(cctx)
		cancel()
		return nil, err
	}
	return t, nil
}

// start runs W2 steps 1-3.
func (t *Term) start(ctx context.Context, cli *clientv3.Client, id string) error {
	bctx, release := t.bind(ctx)
	defer release()
	if err := t.election.Campaign(bctx, id); err != nil {
		return t.cause(fmt.Errorf("state: campaign %s/%s: %w", t.plane, t.inst, err))
	}
	if err := t.bumpEpoch(bctx, cli); err != nil {
		return t.cause(err)
	}
	if err := t.fence(bctx, cli); err != nil {
		return t.cause(err)
	}
	return t.Err()
}

// bumpEpoch is W2 step 2: E = stored epoch + 1, written only while this candidate still leads and the epoch is
// unchanged since it was read.
func (t *Term) bumpEpoch(ctx context.Context, cli *clientv3.Client) error {
	key := EpochKey(t.plane, t.inst)
	for attempt := range epochAttempts {
		get, err := cli.Get(ctx, key)
		if err != nil {
			return fmt.Errorf("state: read epoch %s: %w", key, err)
		}
		var prev int64
		unchanged := clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
		if len(get.Kvs) > 0 {
			if prev, err = parseEpoch(get.Kvs[0].Value); err != nil {
				return fmt.Errorf("%w: %s holds %q", ErrBadEpoch, key, get.Kvs[0].Value)
			}
			unchanged = clientv3.Compare(clientv3.ModRevision(key), "=", get.Kvs[0].ModRevision)
		}
		if prev == math.MaxInt64 {
			return fmt.Errorf("%w: %s is at its maximum", ErrBadEpoch, key)
		}
		e := prev + 1
		if t.hooks != nil && t.hooks.beforeEpochTxn != nil {
			t.hooks.beforeEpochTxn(t, attempt)
		}
		leader := clientv3.Compare(clientv3.CreateRevision(t.election.Key()), "=", t.election.Rev())
		resp, err := cli.Txn(ctx).
			If(leader, unchanged).
			Then(clientv3.OpPut(key, formatEpoch(e))).
			Else(clientv3.OpGet(t.election.Key())).
			Commit()
		if err != nil {
			return fmt.Errorf("state: bump epoch %s: %w", key, err)
		}
		if resp.Succeeded {
			t.epoch = e
			return nil
		}
		if kvs := resp.Responses[0].GetResponseRange().GetKvs(); len(kvs) == 0 || kvs[0].CreateRevision != t.election.Rev() {
			return fmt.Errorf("%w: no longer leads %s/%s", ErrSessionLost, t.plane, t.inst)
		}
		// Still the leader, so only the epoch moved: read it again.
	}
	return fmt.Errorf("%w: %s changed %d times while being bumped", ErrSuperseded, key, epochAttempts)
}

// fence is W2 step 3: put E into the writer key if the key is absent or holds a smaller epoch, and remember the revision
// R of that put. etcd fails a Value compare on a missing key, hence two txns.
//
// A writer key that already holds E or more is another term's. Equal means that epochs were not unique, because an epoch
// key was lost or restored; sharing its R would let two terms write as one, so that is ErrSuperseded too.
func (t *Term) fence(ctx context.Context, cli *clientv3.Client) error {
	key, val := WriterKey(t.plane, t.inst), formatEpoch(t.epoch)
	resp, err := cli.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, val)).
		Commit()
	if err != nil {
		return fmt.Errorf("state: fence: %w", err)
	}
	if resp.Succeeded {
		t.writerRev = resp.Header.Revision
		return nil
	}
	resp, err = cli.Txn(ctx).
		If(clientv3.Compare(clientv3.Value(key), "<", val)).
		Then(clientv3.OpPut(key, val)).
		Else(clientv3.OpGet(key)).
		Commit()
	if err != nil {
		return fmt.Errorf("state: fence: %w", err)
	}
	if resp.Succeeded {
		t.writerRev = resp.Header.Revision
		return nil
	}
	held := "nothing" // deleted between the two txns: nobody should, and the next term starts over
	if kvs := resp.Responses[0].GetResponseRange().GetKvs(); len(kvs) > 0 {
		held = fmt.Sprintf("epoch %q", kvs[0].Value)
	}
	return fmt.Errorf("%w: the writer key holds %s, this term has %d", ErrSuperseded, held, t.epoch)
}

// PutRecord writes this agent's (or the controller's) AgentRecord, bound to the election session's lease
// (PROTOCOL §3.2 W7), so whoever reads it knows the instance has a live agent, and which term. Put it once per term,
// after the first reconcile of the agent's worker and ack keys (W7.3): readers take those keys as fresh while the
// record is there.
//
// The record goes with the term: when the term ends the session stops being renewed and etcd drops the record
// within the session TTL, and Close revokes the lease and drops it at once. A lease etcd no longer knows ends the
// term with ErrSessionLost. The AgentRecord is written only here: Put, Delete and Txn refuse it. Fenced like every
// write.
func (t *Term) PutRecord(ctx context.Context, val string) error {
	if err := t.Err(); err != nil {
		return err
	}
	op := clientv3.OpPut(AgentKey(t.plane, t.inst), val, clientv3.WithLease(t.session.Lease()))
	_, err := t.txn(ctx, writeScope{plane: t.plane, inst: t.inst, record: true}, nil, []clientv3.Op{op}, nil)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.end(fmt.Errorf("%w: the session's lease is gone: %v", ErrSessionLost, err))
		return t.Err()
	}
	return err
}

// Plane is the plane this term leads.
func (t *Term) Plane() Plane { return t.plane }

// Instance is the instance this term leads.
func (t *Term) Instance() string { return t.inst }

// Epoch is E, the epoch this term got (PROTOCOL §2); C3 Attach carries it (E01-D005).
func (t *Term) Epoch() int64 { return t.epoch }

// Done is closed when the term ends: session lost, superseded, or Close.
func (t *Term) Done() <-chan struct{} { return t.done }

// Err is nil while the term runs; then the cause it ended with, matching ErrSessionLost, ErrSuperseded or ErrClosed.
func (t *Term) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// Close ends the term with ErrClosed (unless it had already ended), resigns and revokes the session's lease.
// Errors from resigning and revoking are ignored once the session is lost, and a lease that is already gone
// (expired or revoked before the session noticed) is not an error; with the client already closed
// (Store.Close) neither is tried. Resigning a key that is already gone is a no-op in etcd, not an error.
// Idempotent: later calls return the first call's result.
func (t *Term) Close(ctx context.Context) error {
	t.closeOnce.Do(func() {
		t.end(ErrClosed)
		lost := false
		select {
		case <-t.session.Done():
			lost = true
		default:
		}
		cli := t.session.Client()
		if cli.Ctx().Err() != nil {
			t.session.Orphan()
			return
		}
		var errs []error
		if err := t.election.Resign(ctx); err != nil && !lost {
			errs = append(errs, fmt.Errorf("state: resign %s/%s: %w", t.plane, t.inst, err))
		}
		t.session.Orphan()
		if _, err := cli.Revoke(ctx, t.session.Lease()); err != nil && !lost && !errors.Is(err, rpctypes.ErrLeaseNotFound) {
			errs = append(errs, fmt.Errorf("state: revoke session of %s/%s: %w", t.plane, t.inst, err))
		}
		t.closeErr = errors.Join(errs...)
	})
	return t.closeErr
}

// end ends the term with cause, unless it has already ended. Only the first cause is kept.
//
// Unless Close is ending it, the session also stops being renewed: its lease, and the AgentRecord on it, run out
// within the TTL even if the process lingers after the term (W7). Close revokes the lease instead, at once.
func (t *Term) end(cause error) {
	t.mu.Lock()
	if t.err != nil {
		t.mu.Unlock()
		return
	}
	t.err = cause
	close(t.done)
	t.cancel()
	t.mu.Unlock()
	if t.session != nil && !errors.Is(cause, ErrClosed) {
		go t.session.Orphan()
	}
}

// cause is the term's error if it has ended, else err: a call cut short by the term ending reports why it ended.
func (t *Term) cause(err error) error {
	if e := t.Err(); e != nil {
		return e
	}
	return err
}

// lock takes a one-slot semaphore, unless ctx is done or the term ends first. Semaphores, not mutexes, guard
// whatever is held across etcd calls, so a caller never waits longer than its own ctx.
func (t *Term) lock(ctx context.Context, sem chan struct{}, what string) error {
	select {
	case sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("state: waiting for %s: %w", what, ctx.Err())
	case <-t.done:
		return t.Err()
	}
}

// bind derives a context that is also cancelled when the term ends. If it has ended already, the context is
// cancelled before bind returns (AfterFunc alone would cancel it from another goroutine, a little later).
func (t *Term) bind(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.ctx, cancel)
	if t.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel() }
}

// watchSession ends the term when the election session's keepalive stops, or when the keepalive deadline passes
// (E01-D013, E01-D014). From then on this process may no longer be the leader, so it stops writing at once
// (E1-04). The deadline takes the same path as Session.Done: end with ErrSessionLost, which stops renewal and
// does not revoke (Close still revokes).
func (t *Term) watchSession(ka <-chan *clientv3.LeaseKeepAliveResponse, grantAt time.Time, grantTTL int64) {
	timer := time.NewTimer(time.Until(keepaliveDeadline(grantAt, grantTTL)))
	defer timer.Stop()
	for {
		select {
		case <-t.session.Done():
			t.end(ErrSessionLost)
			return
		case <-t.done:
			return
		case resp, ok := <-ka:
			if !ok {
				ka = nil
				continue
			}
			if d, ok := keepaliveResponseDeadline(resp); ok {
				timer.Reset(time.Until(d))
			}
		case <-timer.C:
			// A response already queued is a renewal the timer must not ignore.
			if d, ok := readKeepAliveDeadline(ka); ok {
				timer.Reset(time.Until(d))
				continue
			}
			t.end(fmt.Errorf("%w: keepalive deadline", ErrSessionLost))
			return
		}
	}
}

// keepaliveDeadline is E01-D013: at + TTL − TTL/3, two thirds of the server TTL.
// at is a time.Now reading, so the result keeps the monotonic clock. ttlSeconds is the TTL in the server
// response, not a locally assumed value; the subtraction is on the duration, so a 2s TTL still ends early.
func keepaliveDeadline(at time.Time, ttlSeconds int64) time.Time {
	ttl := time.Duration(ttlSeconds) * time.Second
	return at.Add(ttl - ttl/3)
}

// keepaliveResponseDeadline is the deadline implied by one keepalive response, observed at time.Now.
func keepaliveResponseDeadline(resp *clientv3.LeaseKeepAliveResponse) (time.Time, bool) {
	if resp == nil || resp.TTL <= 0 {
		return time.Time{}, false
	}
	return keepaliveDeadline(time.Now(), resp.TTL), true
}

// readKeepAliveDeadline reports a queued keepalive response without blocking. A closed or empty channel is
// not a renewal.
func readKeepAliveDeadline(ka <-chan *clientv3.LeaseKeepAliveResponse) (time.Time, bool) {
	if ka == nil {
		return time.Time{}, false
	}
	select {
	case resp, ok := <-ka:
		if !ok {
			return time.Time{}, false
		}
		return keepaliveResponseDeadline(resp)
	default:
		return time.Time{}, false
	}
}

// formatEpoch is the 20-digit zero-padded decimal form, so byte order equals numeric order (PROTOCOL §3.1).
func formatEpoch(e int64) string { return fmt.Sprintf("%020d", e) }

func parseEpoch(v []byte) (int64, error) {
	if len(v) != 20 {
		return 0, ErrBadEpoch
	}
	for _, c := range v {
		if c < '0' || c > '9' {
			return 0, ErrBadEpoch
		}
	}
	return strconv.ParseInt(string(v), 10, 64) // fails past MaxInt64
}
