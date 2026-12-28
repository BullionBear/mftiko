package daemon

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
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

func assignment(t *testing.T, ctx context.Context, srv *etcdtest.Server, id string) (*statev1.SessionDemand, stored, bool) {
	t.Helper()
	st, ok := kvOf(t, ctx, srv, state.SessionDemandKey("sts-tw-1", id))
	if !ok {
		return nil, stored{}, false
	}
	d := &statev1.SessionDemand{}
	mustProto(t, st.val, d)
	return d, st, true
}

// history is every event on srv after rev, up to the current revision. Every
// revision in these tests is a key under /, so the watch reaches it.
func history(t *testing.T, ctx context.Context, srv *etcdtest.Server, rev int64) []*clientv3.Event {
	t.Helper()
	cli := client(t, srv)
	cur, err := cli.Get(ctx, "/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	end := cur.Header.Revision
	if end <= rev {
		return nil
	}
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var out []*clientv3.Event
	for resp := range cli.Watch(wctx, "/", clientv3.WithPrefix(), clientv3.WithRev(rev+1)) {
		if err := resp.Err(); err != nil {
			t.Fatalf("watch: %v", err)
		}
		for _, ev := range resp.Events {
			if ev.Kv.ModRevision > end {
				return out
			}
			out = append(out, ev)
			if ev.Kv.ModRevision == end {
				return out
			}
		}
	}
	t.Fatalf("history ended before revision %d", end)
	return nil
}

// The leader stops without revoking, as a crash or a cut from the store
// would. While it is down, longer than the session TTL, the stale threshold,
// the resync interval and a deps timeout, the world moves on: a spec is added,
// one is ended, a provider's AgentRecord goes and its ack stays READY, and a
// pending session runs past its deps timeout. The next leader relists and
// changes only what differs (N6, W7, E13-D002). No demand or assignment is
// deleted, and a started session's keys are not written at all.
func TestScenarioLeaderDown(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	proxy := etcdtest.NewProxy(t, srv)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cut := topo
	cut.Endpoints = proxy.Endpoints()
	const ttl = 2 * time.Second
	cfg := config(cut, "first", testLog(t))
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
		srv *etcdtest.Server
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
	resp, err := client(t, srv).Get(ctx, "/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		t.Fatal(err)
	}
	rev := resp.Header.Revision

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
		if _, _, ok := recordOf(t, ctx, srv); ok {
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

	cfg = config(topo, "second", testLog(t))
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	cfg.Resync = 50 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	second := startAsync(t, ctx, cfg).ready(30 * time.Second)
	t.Logf("down %s", time.Since(down).Round(time.Millisecond))
	if rec, _, ok := recordOf(t, ctx, srv); !ok || rec.GetEpoch() != 2 {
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
	for _, ev := range history(t, ctx, srv, rev) {
		key := string(ev.Kv.Key)
		if ev.Type == mvccpb.DELETE && strings.Contains(key, "/demand/") {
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

// The leader loses its home region but still reaches jp, and a follower takes
// over. The term ends on the keepalive deadline, before the server deletes the
// election key (E01-D013, E01-D014, E01-D016). Until #277 the old term outlived
// that delete and could still write jp (E13-D005, E13-D039).
func TestScenarioZombieWindow(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	proxy := etcdtest.NewProxy(t, srv)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cut := topo
	cut.Endpoints = proxy.Endpoints()
	const ttl = 2 * time.Second
	cfg := config(cut, "old", testLog(t))
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	old := startAsync(t, ctx, cfg).ready(30 * time.Second)

	tw := client(t, srv)
	prefix := state.ElectionPrefix(state.PlaneCtl, state.ControllerInstance) + "/"
	got, err := tw.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Kvs) != 1 {
		t.Fatalf("%d election keys, want the leader's", len(got.Kvs))
	}
	leaderKey := string(got.Kvs[0].Key)
	// Watch returns only after the server has created the watcher. The Created
	// response stays inside the client unless WithCreatedNotify is set, so it
	// never arrives on wch; a closed channel is how a failed watch shows up.
	wch := tw.Watch(ctx, leaderKey)
	select {
	case resp, ok := <-wch:
		if !ok {
			t.Fatal("watch on the election key closed before it was established")
		}
		if err := resp.Err(); err != nil {
			t.Fatalf("watch election key: %v", err)
		}
		t.Fatalf("watch event before the cut: %v", resp.Events)
	default:
	}

	cfg = config(topo, "new", testLog(t))
	cfg.Planes = planes
	cfg.Term.SessionTTL = ttl
	next := startAsync(t, ctx, cfg)
	if !next.waiting() {
		t.Fatal("follower elected while the leader runs")
	}
	proxy.Cut()
	var ended time.Time
	select {
	case <-old.term.Done():
		ended = time.Now()
	case <-time.After(30 * time.Second):
		t.Fatal("old term did not end")
	}
	if err := old.term.Err(); !errors.Is(err, state.ErrSessionLost) || !strings.Contains(err.Error(), "keepalive deadline") {
		t.Fatalf("old term: %v, want ErrSessionLost from the keepalive deadline", err)
	}
	still, err := tw.Get(ctx, leaderKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(still.Kvs) == 0 {
		t.Fatal("election key was already deleted when the term ended")
	}
	deleted := waitElectionDelete(t, wch, leaderKey)
	t.Logf("election key deleted %s after the term ended", deleted.Sub(ended).Round(time.Millisecond))
	if !deleted.After(ended) {
		t.Fatalf("election key deleted at %s, term ended at %s", deleted, ended)
	}
	next.ready(30 * time.Second)
}

// waitElectionDelete blocks until the server deletes leaderKey, or fails the test.
func waitElectionDelete(t *testing.T, wch clientv3.WatchChan, leaderKey string) time.Time {
	t.Helper()
	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()
	for {
		select {
		case resp, ok := <-wch:
			if !ok {
				t.Fatal("watch closed before the election key was deleted")
			}
			if err := resp.Err(); err != nil {
				t.Fatalf("watch: %v", err)
			}
			for _, ev := range resp.Events {
				if ev.Type == mvccpb.DELETE && string(ev.Kv.Key) == leaderKey {
					return time.Now()
				}
			}
		case <-timer.C:
			t.Fatal("server did not delete the election key after the term ended")
		}
	}
}
