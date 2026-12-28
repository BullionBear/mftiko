package state

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// DefaultSessionTTL is the lease's TTL when TermOptions leaves it 0.
const DefaultSessionTTL = 15 * time.Second

const (
	// campaignPoll is the longest wait before a candidate asks again for a lease another process holds.
	campaignPoll = time.Second
	// resignTimeout bounds giving the lease back after a Campaign that was cut short.
	resignTimeout = 5 * time.Second
	// renewRetry is the wait before a renewal that failed is tried again.
	renewRetry = 200 * time.Millisecond
)

// TermOptions configure Campaign.
type TermOptions struct {
	ID         string        // this process, for people (e.g. host:pid); required
	SessionTTL time.Duration // the lease's TTL; 0 = DefaultSessionTTL
}

// Term is this process's tenure as the agent of one (plane, instance): the lease it holds and the epoch E it got with it
// (PROTOCOL §3.2 W2, E25-D007). Every write goes through a Term and happens only while the lease is held at E.
//
// A term ends once, for the first of: the lease could not be renewed in time, or is another's (ErrSessionLost); a write
// found the lease at another epoch or run out (ErrSuperseded); or Close (ErrClosed). From then on Done is closed and
// every write returns Err without contacting the store; in-flight calls are cancelled. An ended term never resumes: the
// agent exits and systemd restarts it, and the new process campaigns for a new epoch.
//
// Safe for concurrent use.
type Term struct {
	st    *Store
	plane Plane
	inst  string
	epoch int64
	cand  kv.Candidate

	ctx    context.Context // cancelled when the term ends, to abort in-flight calls
	cancel context.CancelFunc
	done   chan struct{}

	mu  sync.Mutex
	err error // the first cause; set under mu before done is closed

	closeOnce sync.Once
	closeErr  error
}

// Campaign blocks until this process holds the lease of (plane, inst), which gives it the next epoch, and returns the
// Term (PROTOCOL §3.2 W2).
//
// ctx bounds the campaign only; the term outlives it. An error on the first try is returned: a store that is away or
// refuses this role is the caller's to report. While it waits for another process to give the lease up, it waits out a
// store that is away too. On error nothing is held.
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
	if _, err := st.topo.RegionOf(inst); err != nil {
		return nil, err
	}
	cand := kv.Candidate{Inst: inst, Token: rand.Text(), Who: opt.ID, Record: AgentKey(p, inst), TTL: opt.SessionTTL}
	if cand.TTL == 0 {
		cand.TTL = DefaultSessionTTL
	}
	for tries := 0; ; tries++ {
		changed := st.c.Changed() // a holder that resigns takes its record along, which wakes this
		sent := time.Now()
		lease, err := st.c.Campaign(ctx, cand)
		if err == nil && lease.Epoch > 0 {
			t := &Term{st: st, plane: p, inst: inst, epoch: lease.Epoch, cand: cand, done: make(chan struct{})}
			t.ctx, t.cancel = context.WithCancel(context.Background())
			go t.keep(renewDeadline(sent, cand.TTL))
			return t, nil
		}
		if err != nil && (ctx.Err() != nil || tries == 0 || !kv.Unavailable(err) || errors.Is(err, ErrStoreClosed)) {
			// The lease may have been taken by the call that seems to have failed. Without this it would run out by itself.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resignTimeout)
			defer cancel()
			_ = st.c.Resign(rctx, cand)
			return nil, fmt.Errorf("state: campaign %s/%s: %w", p, inst, err)
		}
		wait := campaignPoll
		if err == nil {
			wait = min(wait, max(lease.Left, time.Millisecond))
		}
		timer := time.NewTimer(wait)
		select {
		case <-changed:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("state: campaign %s/%s: %w", p, inst, ctx.Err())
		case <-st.c.Done():
			timer.Stop()
			return nil, fmt.Errorf("state: campaign %s/%s: %w", p, inst, ErrStoreClosed)
		}
		timer.Stop()
	}
}

// renewDeadline is when a term whose last renewal was sent at sent must have ended unless it renews again: two thirds
// of the TTL (E01-D013). The store counts the whole TTL from later than that, so an old leader stops writing before a
// new one can be.
func renewDeadline(sent time.Time, ttl time.Duration) time.Time { return sent.Add(ttl - ttl/3) }

// keep renews the lease until the term ends, and ends it when the lease is lost or deadline passes. Renewals go out
// every fifth of the TTL and are given as long: one that hangs on a dead connection leaves time for others.
func (t *Term) keep(deadline time.Time) {
	every := t.cand.TTL / 5
	next := time.NewTimer(every)
	defer next.Stop()
	over := time.NewTimer(time.Until(deadline))
	defer over.Stop()
	for {
		select {
		case <-t.done:
			return
		case <-t.st.c.Done():
			t.end(fmt.Errorf("%w: %w", ErrSessionLost, ErrStoreClosed))
			return
		case <-over.C:
			t.end(fmt.Errorf("%w: not renewed for %s", ErrSessionLost, t.cand.TTL-t.cand.TTL/3))
			return
		case <-next.C:
		}
		sent := time.Now()
		ctx, cancel := context.WithDeadline(t.ctx, minTime(sent.Add(every), deadline))
		held, err := t.st.c.Renew(ctx, t.cand)
		cancel()
		switch {
		case err != nil:
			next.Reset(min(renewRetry, every))
		case !held:
			t.end(fmt.Errorf("%w: the lease ran out or is another's", ErrSessionLost))
			return
		default:
			deadline = renewDeadline(sent, t.cand.TTL)
			over.Reset(time.Until(deadline))
			next.Reset(time.Until(sent.Add(every)))
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// PutRecord writes this agent's (or the controller's) AgentRecord, which the store deletes when the lease ends
// (PROTOCOL §3.2 W7), so whoever reads it knows the instance has a live agent, and which term. Put it once per term,
// after the first reconcile of the agent's worker and ack keys (W7.3): readers take those keys as fresh while the
// record is there.
//
// The record goes with the term: when the term ends the lease stops being renewed and the record goes within the TTL,
// and Close drops it at once. The AgentRecord is written only here: Put, Delete and Txn refuse it. Fenced like every
// write.
func (t *Term) PutRecord(ctx context.Context, val string) error {
	op := kv.OpPut(AgentKey(t.plane, t.inst), val)
	_, err := t.txn(ctx, writeScope{plane: t.plane, inst: t.inst, record: true}, nil, []kv.Op{op}, nil)
	return err
}

// Plane is the plane this term leads.
func (t *Term) Plane() Plane { return t.plane }

// Instance is the instance this term leads.
func (t *Term) Instance() string { return t.inst }

// Epoch is E, the epoch this term got (PROTOCOL §2); C3 Attach carries it (E01-D005).
func (t *Term) Epoch() int64 { return t.epoch }

// Done is closed when the term ends: lease lost, superseded, or Close.
func (t *Term) Done() <-chan struct{} { return t.done }

// Err is nil while the term runs; then the cause it ended with, matching ErrSessionLost, ErrSuperseded or ErrClosed.
func (t *Term) Err() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// Close ends the term with ErrClosed (unless it had already ended) and gives the lease up, with the AgentRecord. A
// lease that is no longer this term's is left alone, and an error is of interest only if the term had not already ended
// by itself. Idempotent: later calls return the first call's result.
func (t *Term) Close(ctx context.Context) error {
	t.closeOnce.Do(func() {
		lost := t.Err() != nil
		t.end(ErrClosed)
		if err := t.st.c.Resign(ctx, t.cand); err != nil && !lost && !errors.Is(err, ErrStoreClosed) {
			t.closeErr = fmt.Errorf("state: resign %s/%s: %w", t.plane, t.inst, err)
		}
	})
	return t.closeErr
}

// end ends the term with cause, unless it has already ended. Only the first cause is kept. The lease is not renewed any
// more, so it and the AgentRecord run out within the TTL even if the process lingers (W7); Close ends them at once.
func (t *Term) end(cause error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return
	}
	t.err = cause
	close(t.done)
	t.cancel()
}

// cause is the term's error if it has ended, else err: a call cut short by the term ending reports why it ended.
func (t *Term) cause(err error) error {
	if e := t.Err(); e != nil {
		return e
	}
	return err
}

// lock takes a one-slot semaphore, unless ctx is done or the term ends first. Semaphores, not mutexes, guard
// whatever is held across calls of the store, so a caller never waits longer than its own ctx.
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
