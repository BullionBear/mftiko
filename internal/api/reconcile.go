package api

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/puddle/v2"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

// runReconcile runs reconcileOnce on a timer and when the mirror changes (E10-D070).
// Every replica runs it. Writes are conditional. There is no leader.
func (s *Server) runReconcile() {
	defer s.wg.Done()
	every := s.cfg.ReconcileEvery
	if every <= 0 {
		every = reconcileEveryDefault
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	s.reconcileOnce(s.ctx)
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.reconcileOnce(s.ctx)
		case <-s.reconcileKick:
			s.reconcileOnce(s.ctx)
		}
	}
}

// watchMirror turns mirror notifications into one coalesced reconcile. The channel is never closed
// (state.Mirror); canceling ctx is what stops the watch, which runMirror does when Run returns.
func (s *Server) watchMirror(ctx context.Context, m *state.Mirror) {
	defer s.wg.Done()
	notify := m.Notify()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.ctx.Done():
			return
		case <-notify:
			s.ring()
			s.kickReconcile()
			select {
			case <-m.Synced():
				s.applyPubkeys(m.Snapshot())
			default:
			}
		}
	}
}

func (s *Server) kickReconcile() {
	if s.reconcileKick == nil {
		return
	}
	select {
	case s.reconcileKick <- struct{}{}:
	default:
	}
}

// reconcileOnce is one pass over what time passing, or another process, leaves for the API to do (E25-D017): sealboxes that
// no longer fit their TD instance's public key, Idempotency-Keys older than a day, sessions past their retention (W5) and
// replicas past their grace. What the API writes itself needs no repair: the rows and the store change in one transaction.
// Tests call it; the loop calls it too, so the mutex keeps one pass.
func (s *Server) reconcileOnce(ctx context.Context) {
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()
	defer s.reconcilePasses.Add(1)
	if err := ctx.Err(); err != nil || s.stopped() {
		return
	}
	if err := s.refreshReplicas(ctx); err != nil && !s.quiet(err) {
		s.log.Error().Err(err).Msg("refresh account replicas")
	}
	if err := ctx.Err(); err != nil || s.stopped() {
		return
	}
	if err := s.expireIdempotency(ctx, s.now().UTC().Add(-idempotencyTTL)); err != nil {
		s.logDB(err, "", "", "expire idempotency keys")
	}
	s.retain(ctx)
	// Replica expiry sees the ended_at that retain just wrote (E21-D056).
	s.expireReplicas(ctx)
}

// reachable reports whether a key of inst can be read and written now: inst is in the deployment, and the store is
// available.
func (s *Server) reachable(inst string) bool {
	_, err := s.cfg.Topology.RegionOf(inst)
	return err == nil && s.available()
}

// noteMissing logs and counts a session without a record: the API writes both together, so someone else wrote the spec
// (E10-D072, E10-D081).
func (s *Server) noteMissing(sessionID, sts, msg string) {
	n := s.missingRecord.Add(1)
	s.log.Error().Str("session_id", sessionID).Str("sts_instance", sts).Int64("count", n).Msg(msg)
}

func (s *Server) quiet(err error) bool {
	// puddle.ErrClosedPool is what pgxpool.Acquire returns after Close. Drain closes the audit
	// pool before stop cancels s.ctx, so a closed pool is a quiet stop even while s.ctx is live.
	return err == nil || s.stopped() || errors.Is(err, context.Canceled) || errors.Is(err, puddle.ErrClosedPool)
}

func (s *Server) logDB(err error, sessionID, sts, msg string) {
	if s.quiet(err) {
		return
	}
	ev := s.log.Error().Err(err)
	if sessionID != "" {
		ev = ev.Str("session_id", sessionID)
	}
	if sts != "" {
		ev = ev.Str("sts_instance", sts)
	}
	ev.Msg(msg)
}
