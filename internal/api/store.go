package api

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// reading is this process's copy of the store (E10-D025, E25-D002). ok is false until the first sync, and while the store
// has not been heard from within unavailable_after (E10-D014). view is then empty and says nothing about what exists.
type reading struct {
	view state.View
	ok   bool
}

// storeSnap is what the mirror last reported.
type storeSnap struct {
	synced  bool
	contact time.Time
	rev     int64
}

// available is E10-D014's test: the first sync has finished, and the store was heard from no more than threshold ago
// (strictly older is unavailable, as for the controller). Readiness and the id checks of writes (E10-D042) share it.
func (s storeSnap) available(now time.Time, threshold time.Duration) bool {
	return s.synced && !s.contact.IsZero() && now.Sub(s.contact) <= threshold
}

// observe is the mirror's copy as it stands, available or not.
func (s *Server) observe() (state.View, storeSnap) {
	m := s.mirror.Load()
	if m == nil {
		return state.View{}, storeSnap{}
	}
	snap := storeSnap{contact: m.LastContact()} // before the snapshot, which is at least that new
	select {
	case <-m.Synced():
		snap.synced = true
	default:
	}
	view := m.Snapshot()
	snap.rev = view.Rev
	return view, snap
}

// read is the copy a request answers from.
func (s *Server) read() reading {
	view, snap := s.observe()
	if !snap.available(s.now(), s.cfg.UnavailableAfter) {
		return reading{}
	}
	s.rememberAgents(view)
	return reading{view: view, ok: true}
}

// available reports whether read would have a copy, without making one.
func (s *Server) available() bool {
	m := s.mirror.Load()
	if m == nil {
		return false
	}
	select {
	case <-m.Synced():
	default:
		return false
	}
	return storeSnap{synced: true, contact: m.LastContact()}.available(s.now(), s.cfg.UnavailableAfter)
}

// runMirror keeps the one mirror of the whole keyspace, for the life of the process.
func (s *Server) runMirror() {
	defer s.wg.Done()
	opt := s.cfg.Mirror
	opt.Log = &s.log
	m, err := state.NewMirror(s.st.Reader(), keyPrefix, opt)
	if err != nil {
		s.log.Error().Err(err).Msg("mirror")
		return
	}
	s.mirror.Store(m)
	s.wg.Add(1)
	go s.watchMirror(s.ctx, m)
	if err := m.Run(s.ctx); err != nil && !s.stopped() {
		s.log.Error().Err(err).Msg("mirror stopped")
	}
}

// changed returns a channel that is closed at the mirror's next change. Take it before reading the mirror.
func (s *Server) changed() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bell == nil {
		s.bell = make(chan struct{})
	}
	return s.bell
}

func (s *Server) ring() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bell != nil {
		close(s.bell)
		s.bell = nil
	}
}

// sessionsDeletedSince is the sessions deleted after rev that the mirror does not have, sorted. It fails when the store
// has already forgotten some of them, or has never been at rev.
func (s *Server) sessionsDeletedSince(ctx context.Context, rev int64) ([]string, error) {
	ch, err := s.st.Reader().Changes(ctx, keyPrefix, kv.PrefixEnd(keyPrefix), rev)
	if err != nil {
		return nil, err
	}
	if rev < ch.Compacted || rev > ch.Revision {
		return nil, fmt.Errorf("api: nothing is known since revision %d: the store is at %d and forgot what was deleted up to %d",
			rev, ch.Revision, ch.Compacted)
	}
	rd := s.read()
	if !rd.ok {
		return nil, errRegionUnavailable
	}
	now := sessionIDs(rd.view)
	var out []string
	for _, e := range ch.Events {
		if !e.Deleted {
			continue
		}
		_, inst, err := state.Owner(e.Key)
		if err != nil {
			continue
		}
		if id := sessionIDOfSpec(e.Key, inst); id != "" {
			if _, ok := now[id]; !ok {
				out = append(out, id)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
