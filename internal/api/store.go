package api

import (
	"context"
	"slices"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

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
	bo := s.minBackoff
	for {
		if s.stopped() {
			return
		}
		r, err := s.st.Reader(s.ctx)
		if s.stopped() {
			return
		}
		if err != nil {
			s.log.Warn().Err(err).Msg("mirror dial")
			if !s.sleep(bo) {
				return
			}
			bo = min(bo*2, s.maxBackoff)
			continue
		}
		opt := s.cfg.Mirror
		opt.Log = &s.log
		m, err := state.NewMirror(r, keyPrefix, opt)
		if err != nil {
			s.log.Error().Err(err).Msg("mirror")
			return
		}
		s.mirror.Store(m)
		ctx, cancel := context.WithCancel(s.ctx)
		s.wg.Add(1)
		go s.watchMirror(ctx, m)
		err = m.Run(s.ctx)
		cancel()
		if s.stopped() {
			return
		}
		s.log.Warn().Err(err).Msg("mirror stopped")
		if !s.sleep(bo) {
			return
		}
		bo = min(bo*2, s.maxBackoff)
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

const listPage int64 = 500

// sessionsDeletedSince is the sessions that existed at rev and do not in the mirror, sorted. It fails when the store no
// longer has that revision.
func (s *Server) sessionsDeletedSince(ctx context.Context, rev int64) ([]string, error) {
	r, err := s.st.Reader(ctx)
	if err != nil {
		return nil, err
	}
	rd := s.read()
	if !rd.ok {
		return nil, errRegionUnavailable
	}
	now := sessionIDs(rd.view)
	var out []string
	key, end := keyPrefix, clientv3.GetPrefixRangeEnd(keyPrefix)
	for {
		resp, err := r.Get(ctx, key, clientv3.WithRange(end), clientv3.WithRev(rev), clientv3.WithLimit(listPage), clientv3.WithKeysOnly())
		if err != nil {
			return nil, err
		}
		for _, kv := range resp.Kvs {
			_, inst, err := state.Owner(string(kv.Key))
			if err != nil {
				continue
			}
			if id := sessionIDOfSpec(string(kv.Key), inst); id != "" {
				if _, ok := now[id]; !ok {
					out = append(out, id)
				}
			}
		}
		if !resp.More || len(resp.Kvs) == 0 {
			break
		}
		key = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
	slices.Sort(out)
	return out, nil
}
