package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// scenarioSpec runs one feed on md, with deps_timeout_s timeout.
func scenarioSpec(md, feed string, timeout uint32) *sessionv1.SessionSpec {
	return &sessionv1.SessionSpec{
		Name:         "s",
		DesiredState: sessionv1.DesiredState_DESIRED_STATE_RUNNING,
		DepsTimeoutS: timeout,
		Feeds:        []*sessionv1.FeedDecl{{Feed: feed, MdInstance: md}},
	}
}

func assignment(t *testing.T, ctx context.Context, srv *kvtest.Server, id string) (*statev1.SessionDemand, stored, bool) {
	t.Helper()
	st, ok := kvOf(t, ctx, srv, state.SessionDemandKey("sts-tw-1", id))
	if !ok {
		return nil, stored{}, false
	}
	d := &statev1.SessionDemand{}
	mustProto(t, st.val, d)
	return d, st, true
}

// demands is the create_revision of every demand and assignment.
func demands(t *testing.T, ctx context.Context, srv *kvtest.Server) map[string]int64 {
	t.Helper()
	resp, err := client(t, srv).Get(ctx, "/", kv.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, e := range resp.Kvs {
		if strings.Contains(e.Key, "/demand/") {
			out[e.Key] = e.CreateRevision
		}
	}
	return out
}

// The leader stops without resigning, as a crash or a cut from the store
// would. While it is down, longer than the session TTL, the stale threshold,
// the resync interval and a deps timeout, the world moves on: a spec is added,
// one is ended, a provider's AgentRecord goes and its ack stays READY, and a
// pending session runs past its deps timeout. The next leader relists and
// changes only what differs (N6, W7, E13-D002). No demand or assignment is
// deleted, and a started session's keys are not written at all.
func TestScenarioLeaderDown(t *testing.T) {
	ctx := t.Context()
	srv := shared.Take(t)
	proxy := kvtest.NewProxy(t, srv)
	topo, planes := mixedTopo()
	applyPlanes(t, topo, planes, srv)
	const ttl = 2 * time.Second
	cfg := config(srv, topo, "first", testLog(t))
	cfg.DSN = proxy.DSNAs(srv, state.ControllerInstance)
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	cfg.Resync = 50 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	first := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, first)

	const kept, ended, late, fresh = "kept01", "ended1", "late01", "fresh1"
	keptFeed := state.MDDemandKey("md-jp-1", kept, "feed/trade.K")
	keptAck := state.MDAckKey("md-jp-1", kept, "feed/trade.K")
	endedAck := state.MDAckKey("md-tw-1", ended, "feed/trade.E")
	mdAgent := state.AgentKey(state.PlaneMD, "md-jp-1")
	putProto(t, ctx, srv, mdAgent, &statev1.AgentRecord{Plane: "md", Instance: "md-jp-1", Epoch: 1})
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", kept), scenarioSpec("md-jp-1", "trade.K", 3600))
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", ended), scenarioSpec("md-tw-1", "trade.E", 3600))
	until(t, 20*time.Second, "both demands are stored", func() error {
		if !present(t, ctx, srv, keptFeed) ||
			!present(t, ctx, srv, state.MDDemandKey("md-tw-1", ended, "feed/trade.E")) {
			return errors.New("demand missing")
		}
		return nil
	})
	ready := &statev1.EntryStatus{State: statev1.EntryState_ENTRY_STATE_READY, Subject: "md.v1.f.x"}
	putProto(t, ctx, srv, keptAck, ready)
	putProto(t, ctx, srv, endedAck, ready)
	until(t, 20*time.Second, "both sessions are started", func() error {
		for _, id := range []string{kept, ended} {
			if d, _, ok := assignment(t, ctx, srv, id); !ok || !d.GetStart() {
				return fmt.Errorf("%s %+v", id, d)
			}
		}
		return nil
	})
	const timeout = 3
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", late), scenarioSpec("md-tw-1", "trade.L", timeout))
	var lateIssued int64
	until(t, 20*time.Second, "the late session is assigned", func() error {
		d, _, ok := assignment(t, ctx, srv, late)
		if !ok || d.GetIssuedAtNs() == 0 {
			return errors.New("no assignment")
		}
		lateIssued = d.GetIssuedAtNs()
		return nil
	})
	settled(t, first)

	keptKeys := []struct {
		srv *kvtest.Server
		key string
	}{
		{srv, state.SessionDemandKey("sts-tw-1", kept)}, {srv, keptFeed},
	}
	before := map[string]stored{}
	for _, item := range keptKeys {
		st, ok := kvOf(t, ctx, item.srv, item.key)
		if !ok {
			t.Fatalf("missing %s", item.key)
		}
		before[item.key] = st
	}
	existed := demands(t, ctx, srv)

	down := time.Now()
	proxy.Cut()
	if err := first.Wait(); !errors.Is(err, state.ErrSessionLost) {
		t.Fatalf("first exit: %v", err)
	}

	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", fresh), scenarioSpec("md-jp-1", "trade.F", 3600))
	endedSpec := scenarioSpec("md-tw-1", "trade.E", 3600)
	endedSpec.DesiredState = sessionv1.DesiredState_DESIRED_STATE_ENDED
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", ended), endedSpec)
	if _, err := client(t, srv).Delete(ctx, mdAgent); err != nil {
		t.Fatal(err)
	}
	until(t, 20*time.Second, "the first leader's record expires", func() error {
		if _, ok := recordOf(t, ctx, srv); ok {
			return errors.New("record still there")
		}
		return nil
	})
	// Down past every threshold: TTL, StaleAfter, Resync and the late
	// session's deps timeout.
	if wait := time.Until(time.Unix(0, lateIssued).Add(timeout*time.Second + time.Second)); wait > 0 {
		time.Sleep(wait)
	}
	for _, item := range keptKeys {
		if st, ok := kvOf(t, ctx, item.srv, item.key); !ok || st != before[item.key] {
			t.Fatalf("%s changed while no leader ran: %+v present %v", item.key, st, ok)
		}
	}

	cfg = config(srv, topo, "second", testLog(t))
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	cfg.Resync = 50 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	second := startAsync(t, ctx, cfg).ready(30 * time.Second)
	t.Logf("down %s", time.Since(down).Round(time.Millisecond))
	if rec, ok := recordOf(t, ctx, srv); !ok || rec.GetEpoch() != 2 {
		t.Fatalf("second record %+v present %v", rec, ok)
	}
	until(t, 20*time.Second, "the new leader aligns what changed", func() error {
		d, _, ok := assignment(t, ctx, srv, ended)
		if !ok || d.GetDesired() != sessionv1.DesiredState_DESIRED_STATE_ENDED || d.GetEndReason() != "ended_by_spec" {
			return fmt.Errorf("ended %+v", d)
		}
		d, _, ok = assignment(t, ctx, srv, late)
		if !ok || d.GetEndReason() != "deps_timeout" || d.GetIssuedAtNs() != lateIssued {
			return fmt.Errorf("late %+v", d)
		}
		if _, _, ok := assignment(t, ctx, srv, fresh); !ok {
			return errors.New("fresh not assigned")
		}
		if !present(t, ctx, srv, state.MDDemandKey("md-jp-1", fresh, "feed/trade.F")) {
			return errors.New("fresh demand missing")
		}
		return nil
	})
	settled(t, second)

	d, _, _ := assignment(t, ctx, srv, kept)
	if !d.GetStart() || d.GetEndReason() != "" {
		t.Fatalf("kept session changed: %+v", d)
	}
	if !second.View().Acks[keptAck].LastKnown {
		t.Fatal("the ack of a provider without an AgentRecord is not last known")
	}
	for _, item := range keptKeys {
		if st, ok := kvOf(t, ctx, item.srv, item.key); !ok || st != before[item.key] {
			t.Fatalf("new leader rewrote %s: was %+v now %+v present %v", item.key, before[item.key], st, ok)
		}
	}
	now := demands(t, ctx, srv)
	for key, rev := range existed {
		if now[key] != rev { // gone, or made anew
			t.Errorf("%s deleted across the restart", key)
		}
	}
}

// supervise runs cfg as systemd would with Restart=on-failure (E13-D015): a term
// that ends with an error is started again after a short pause. starts counts
// elections. It returns when ctx is canceled.
func supervise(t *testing.T, ctx context.Context, cfg Config, starts *atomic.Int32) {
	t.Helper()
	for ctx.Err() == nil {
		c, err := Start(ctx, cfg)
		if err == nil {
			starts.Add(1)
			err = c.Wait()
		}
		if err == nil || ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// The leader is cut off from the store and a follower takes over. The term ends on its own deadline, before its lease
// runs out in the store (E01-D013, E01-D014, E01-D016), so the two never overlap. Until #277 the old term outlived its
// lease (E13-D005, E13-D039).
func TestScenarioZombieWindow(t *testing.T) {
	ctx := t.Context()
	srv := shared.Take(t)
	proxy := kvtest.NewProxy(t, srv)
	topo, planes := mixedTopo()
	applyPlanes(t, topo, planes, srv)
	const ttl = 2 * time.Second
	cfg := config(srv, topo, "old", testLog(t))
	cfg.DSN = proxy.DSNAs(srv, state.ControllerInstance)
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	old := startAsync(t, ctx, cfg).ready(30 * time.Second)
	conn := srv.Conn(t)

	cfg = config(srv, topo, "new", testLog(t))
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	next := startAsync(t, ctx, cfg)
	if !next.waiting() {
		t.Fatal("follower elected while the leader runs")
	}
	proxy.Cut()
	select {
	case <-old.term.Done():
	case <-time.After(30 * time.Second):
		t.Fatal("old term did not end")
	}
	var left float64
	var epoch int64
	if err := conn.QueryRow(ctx, `SELECT epoch, extract(epoch FROM expires_at - clock_timestamp()) FROM cp.lease WHERE inst = $1`,
		state.ControllerInstance).Scan(&epoch, &left); err != nil {
		t.Fatal(err)
	}
	t.Logf("the lease had %.0f ms left when the term ended", left*1000)
	if epoch != old.term.Epoch() || left <= 0 {
		t.Fatalf("epoch %d, %.3f s left on the lease when term %d ended", epoch, left, old.term.Epoch())
	}
	if err := old.term.Err(); !errors.Is(err, state.ErrSessionLost) {
		t.Fatalf("old term: %v, want ErrSessionLost", err)
	}
	next.ready(30 * time.Second)
}
