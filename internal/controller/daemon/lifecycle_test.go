package daemon

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/controller"
	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

func probeMirror() state.MirrorOptions {
	return state.MirrorOptions{
		ProbeInterval: 100 * time.Millisecond,
		MinBackoff:    50 * time.Millisecond,
		MaxBackoff:    200 * time.Millisecond,
	}
}

func present(t *testing.T, ctx context.Context, srv *etcdtest.Server, key string) bool {
	t.Helper()
	_, ok := kvOf(t, ctx, srv, key)
	return ok
}

// serverKey is one etcd key and the server it lives on.
type serverKey struct {
	srv *etcdtest.Server
	key string
}

// goneAfterAssignment is one poll of an ordered removal. It reads the assignment first, then each demand. The
// reads are separate Gets and can sit on different srv, so they are not one snapshot. Reading a demand first
// lets both delete rounds land before the assignment is read, and the poll reports a demand the controller has
// already removed. Once the assignment is gone, those demands were removed on an earlier round and nothing writes
// them back, so one that is still present is the ordering failure.
func goneAfterAssignment(t *testing.T, ctx context.Context, assign serverKey, demands ...serverKey) error {
	t.Helper()
	if present(t, ctx, assign.srv, assign.key) {
		return errors.New("still present")
	}
	for _, d := range demands {
		if present(t, ctx, d.srv, d.key) {
			t.Fatalf("assignment removed while a demand remains: %s", d.key)
		}
	}
	return nil
}

// A terminal session keeps every demand until its worker key is gone. While the
// view is stale nothing goes, though the worker key has. Then the demands go,
// and the assignment last.
// Spec, status and ack stay (E13-D033, E13-D035, E13-D009).
func TestLifecycleOrder(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	proxy := etcdtest.NewProxy(t, srv)
	topo, planes := mixedTopo(srv)
	topo.Endpoints = proxy.Endpoints()
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	cfg.Resync = 40 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, c)

	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", deriveSess), sampleSpec())
	sessKey := state.SessionDemandKey("sts-tw-1", deriveSess)
	twKey := state.MDDemandKey("md-tw-1", deriveSess, "select/near")
	feedKey := state.MDDemandKey("md-jp-1", deriveSess, "feed/trade.BinanceUM_Perp_BTCUSDT")
	tdKey := state.TDDemandKey("td-jp-1", deriveSess, 7)
	specKey := state.SessionSpecKey("sts-tw-1", deriveSess)
	statusKey := state.SessionStatusKey("sts-tw-1", deriveSess)
	ackKey := state.MDAckKey("md-tw-1", deriveSess, "select/near")
	hash := state.WorkerHash("sts/" + deriveSess)
	workerKey := state.WorkerStatusKey(state.PlaneSTS, "sts-tw-1", hash)
	agentKey := state.AgentKey(state.PlaneSTS, "sts-tw-1")

	until(t, 20*time.Second, "the derived demands are stored", func() error {
		for _, item := range []struct {
			srv *etcdtest.Server
			key string
		}{
			{srv, sessKey}, {srv, twKey},
			{srv, feedKey}, {srv, tdKey},
		} {
			if !present(t, ctx, item.srv, item.key) {
				return fmt.Errorf("missing %s", item.key)
			}
		}
		return nil
	})

	putProto(t, ctx, srv, workerKey, &statev1.WorkerStatus{Phase: "RUNNING"})
	putProto(t, ctx, srv, agentKey, &statev1.AgentRecord{Plane: "sts", Instance: "sts-tw-1", Epoch: 1})
	putProto(t, ctx, srv, ackKey, &statev1.EntryStatus{State: statev1.EntryState_ENTRY_STATE_READY})
	putProto(t, ctx, srv, statusKey, &statev1.SessionStatus{Phase: statev1.Phase_PHASE_DONE})

	afterRound(t, c, func() error {
		sess := c.View().Sessions[controller.SessionRef("sts-tw-1", deriveSess)]
		if sess.Status.GetPhase() != statev1.Phase_PHASE_DONE || sess.Worker == nil {
			return fmt.Errorf("status %v worker %v", sess.Status.GetPhase(), sess.Worker != nil)
		}
		return nil
	})
	for _, item := range []struct {
		srv *etcdtest.Server
		key string
	}{
		{srv, sessKey}, {srv, twKey},
		{srv, feedKey}, {srv, tdKey},
	} {
		if !present(t, ctx, item.srv, item.key) {
			t.Fatalf("worker still present, but %s was deleted", item.key)
		}
	}

	proxy.Cut()
	waitStale(t, c)
	if !present(t, ctx, srv, twKey) || !present(t, ctx, srv, sessKey) {
		t.Fatal("demands deleted while the worker key was still there")
	}

	if _, err := client(t, srv).Delete(ctx, workerKey); err != nil {
		t.Fatal(err)
	}
	waitStale(t, c)
	for _, item := range []struct {
		srv *etcdtest.Server
		key string
	}{
		{srv, twKey}, {srv, feedKey}, {srv, tdKey}, {srv, sessKey},
		{srv, specKey}, {srv, statusKey}, {srv, ackKey},
		{srv, agentKey},
	} {
		if !present(t, ctx, item.srv, item.key) {
			t.Fatalf("deleted while the view was stale: %s", item.key)
		}
	}
	if present(t, ctx, srv, workerKey) {
		t.Fatal("worker key was rewritten")
	}

	proxy.Restore()
	waitFresh(t, c)
	until(t, 20*time.Second, "the remaining demands go, then the assignment", func() error {
		return goneAfterAssignment(t, ctx, serverKey{srv, sessKey},
			serverKey{srv, twKey}, serverKey{srv, feedKey}, serverKey{srv, tdKey})
	})
	for _, key := range []string{specKey, statusKey, ackKey, agentKey} {
		if !present(t, ctx, srv, key) {
			t.Fatalf("controller deleted %s", key)
		}
	}
}

// An orphan put while the controller is up survives notify rounds and is
// removed by the next full resync. A demand whose session exists is not.
func TestOrphanRemovedOnResync(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	cfg.Resync = 40 * time.Millisecond
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, c)

	const live = "live01"
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", live), &sessionv1.SessionSpec{
		Name: "s", DesiredState: sessionv1.DesiredState_DESIRED_STATE_ENDED,
	})
	until(t, 20*time.Second, "the live session is in the view", func() error {
		if c.View().Sessions[controller.SessionRef("sts-tw-1", live)].Spec.GetName() != "s" {
			return errors.New("spec missing")
		}
		return nil
	})
	liveKey := state.MDDemandKey("md-jp-1", live, "feed/x")
	orphanKey := state.MDDemandKey("md-jp-1", "nope", "feed/x")
	entry := &statev1.DemandEntry{Target: &statev1.DemandEntry_Feed{Feed: "x"}}
	putProto(t, ctx, srv, liveKey, entry)
	putProto(t, ctx, srv, orphanKey, entry)

	mark := c.Stats().Full
	until(t, 20*time.Second, "the next full resync removes the orphan", func() error {
		if present(t, ctx, srv, orphanKey) {
			return errors.New("orphan still present")
		}
		if c.Stats().Full <= mark {
			t.Fatal("orphan removed without a full resync")
		}
		return nil
	})
	if !present(t, ctx, srv, liveKey) {
		t.Fatal("a demand whose session exists was removed")
	}
	if c.View().Sessions[controller.SessionRef("sts-tw-1", live)].Spec.GetName() != "s" {
		t.Fatal("the live spec was removed")
	}
}

// A mirror notify reconciles, but it is not a full resync, so an orphan stays.
func TestOrphanNotRemovedOnNotify(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	cfg.Resync = time.Hour
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, c)

	key := state.MDDemandKey("md-jp-1", "nope", "feed/x")
	putProto(t, ctx, srv, key, &statev1.DemandEntry{Target: &statev1.DemandEntry_Feed{Feed: "x"}})
	until(t, 20*time.Second, "the orphan is in the view", func() error {
		if c.View().Demands[key].Key == "" {
			return errors.New("not listed")
		}
		return nil
	})
	full, rounds := c.Stats().Full, c.Stats().Rounds
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", "other"), &sessionv1.SessionSpec{
		Name: "o", DesiredState: sessionv1.DesiredState_DESIRED_STATE_ENDED,
	})
	until(t, 20*time.Second, "a later notify round has run", func() error {
		st := c.Stats()
		if st.Rounds <= rounds {
			return fmt.Errorf("rounds %d", st.Rounds)
		}
		if c.View().Sessions[controller.SessionRef("sts-tw-1", "other")].Spec.GetName() != "o" {
			return errors.New("spec not in the view")
		}
		return nil
	})
	if !present(t, ctx, srv, key) {
		t.Fatal("a notify round removed the orphan")
	}
	if got := c.Stats().Full; got != full {
		t.Fatalf("full rounds %d, was %d", got, full)
	}
}

// A retired STS instance ends its session and releases demands even while the
// status is non-terminal and the worker key is still there (E12-D034).
func TestRetireSTSReleasesDemands(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	cfg.Resync = 40 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, c)

	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", deriveSess), sampleSpec())
	sessKey := state.SessionDemandKey("sts-tw-1", deriveSess)
	twKey := state.MDDemandKey("md-tw-1", deriveSess, "select/near")
	feedKey := state.MDDemandKey("md-jp-1", deriveSess, "feed/trade.BinanceUM_Perp_BTCUSDT")
	tdKey := state.TDDemandKey("td-jp-1", deriveSess, 7)
	specKey := state.SessionSpecKey("sts-tw-1", deriveSess)
	statusKey := state.SessionStatusKey("sts-tw-1", deriveSess)
	hash := state.WorkerHash("sts/" + deriveSess)
	workerKey := state.WorkerStatusKey(state.PlaneSTS, "sts-tw-1", hash)

	until(t, 20*time.Second, "the derived demands are stored", func() error {
		for _, item := range []struct {
			srv *etcdtest.Server
			key string
		}{
			{srv, sessKey}, {srv, twKey},
			{srv, feedKey}, {srv, tdKey},
		} {
			if !present(t, ctx, item.srv, item.key) {
				return fmt.Errorf("missing %s", item.key)
			}
		}
		return nil
	})
	putProto(t, ctx, srv, workerKey, &statev1.WorkerStatus{Phase: "RUNNING"})
	putProto(t, ctx, srv, statusKey, &statev1.SessionStatus{Phase: statev1.Phase_PHASE_RUNNING})
	mark := c.Stats().Rounds
	until(t, 20*time.Second, "more rounds with the worker still present", func() error {
		if c.Stats().Rounds < mark+2 {
			return errors.New("waiting")
		}
		return nil
	})
	for _, item := range []struct {
		srv *etcdtest.Server
		key string
	}{
		{srv, sessKey}, {srv, twKey},
		{srv, feedKey}, {srv, tdKey}, {srv, workerKey},
	} {
		if !present(t, ctx, item.srv, item.key) {
			t.Fatalf("deleted before retirement: %s", item.key)
		}
	}

	if _, err := client(t, srv).Put(ctx, state.RetiredKey("sts-tw-1"), "sts-tw-1"); err != nil {
		t.Fatal(err)
	}
	ref := controller.SessionRef("sts-tw-1", deriveSess)
	var saw bool
	until(t, 20*time.Second, "the assignment ends because the instance retired", func() error {
		if c.View().Sessions[ref].Demand.GetEndReason() == "instance_retired" {
			saw = true
			return nil
		}
		st, ok := kvOf(t, ctx, srv, sessKey)
		if ok {
			var d statev1.SessionDemand
			mustProto(t, st.val, &d)
			if d.GetEndReason() == "instance_retired" {
				saw = true
				return nil
			}
			return fmt.Errorf("reason %q", d.GetEndReason())
		}
		if saw {
			return nil
		}
		return errors.New("session demand is gone and the reason was not instance_retired")
	})
	if !saw {
		t.Fatal("missed instance_retired")
	}
	until(t, 20*time.Second, "demands and the assignment are gone", func() error {
		for _, item := range []struct {
			srv *etcdtest.Server
			key string
		}{
			{srv, twKey}, {srv, feedKey},
			{srv, tdKey}, {srv, sessKey},
		} {
			if present(t, ctx, item.srv, item.key) {
				return fmt.Errorf("still present %s", item.key)
			}
		}
		return nil
	})
	for _, key := range []string{specKey, statusKey, workerKey, state.RetiredKey("sts-tw-1")} {
		if !present(t, ctx, srv, key) {
			t.Fatalf("controller deleted %s", key)
		}
	}
}

func TestRetireMDKeepsExistingDemands(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	cfg.Resync = 40 * time.Millisecond
	cfg.StaleAfter = time.Second
	cfg.Mirror = probeMirror()
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	waitFresh(t, c)

	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", deriveSess), sampleSpec())
	sessKey := state.SessionDemandKey("sts-tw-1", deriveSess)
	feedKey := state.MDDemandKey("md-jp-1", deriveSess, "feed/trade.BinanceUM_Perp_BTCUSDT")
	until(t, 20*time.Second, "the feed demand is stored", func() error {
		if !present(t, ctx, srv, feedKey) || !present(t, ctx, srv, sessKey) {
			return errors.New("missing")
		}
		return nil
	})
	if _, err := client(t, srv).Put(ctx, state.RetiredKey("md-jp-1"), "md-jp-1"); err != nil {
		t.Fatal(err)
	}
	until(t, 20*time.Second, "the view lists the retired MD", func() error {
		if _, ok := c.View().Retired["md-jp-1"]; !ok {
			return errors.New("not yet")
		}
		return nil
	})
	mark := c.Stats().Rounds
	until(t, 20*time.Second, "rounds after the MD retired", func() error {
		if c.Stats().Rounds < mark+2 {
			return errors.New("waiting")
		}
		return nil
	})
	st, ok := kvOf(t, ctx, srv, sessKey)
	if !ok {
		t.Fatal("assignment deleted")
	}
	var d statev1.SessionDemand
	mustProto(t, st.val, &d)
	if d.GetDesired() != sessionv1.DesiredState_DESIRED_STATE_RUNNING || d.GetEndReason() == "invalid_spec" {
		t.Fatalf("existing assignment desired=%s reason=%s", d.GetDesired(), d.GetEndReason())
	}
	if !present(t, ctx, srv, feedKey) {
		t.Fatal("existing feed demand was deleted")
	}
}

func TestRetireProviderBlocksNewAssignment(t *testing.T) {
	for _, tc := range []struct {
		name, inst string
	}{
		{"md", "md-jp-1"},
		{"td", "td-jp-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			srv := etcdtest.Start(t)
			topo, planes := mixedTopo(srv)
			applyPlanes(t, ctx, topo, planes, srv)
			cfg := config(topo, t.Name(), testLog(t))
			cfg.Planes = planes
			cfg.Resync = 40 * time.Millisecond
			cfg.StaleAfter = time.Second
			cfg.Mirror = probeMirror()
			c := startAsync(t, ctx, cfg).ready(30 * time.Second)
			waitFresh(t, c)
			if _, err := client(t, srv).Put(ctx, state.RetiredKey(tc.inst), tc.inst); err != nil {
				t.Fatal(err)
			}
			until(t, 20*time.Second, "the view lists "+tc.inst, func() error {
				if _, ok := c.View().Retired[tc.inst]; !ok {
					return errors.New("not yet")
				}
				return nil
			})
			const id = "def456"
			putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", id), sampleSpec())
			sessKey := state.SessionDemandKey("sts-tw-1", id)
			feedKey := state.MDDemandKey("md-jp-1", id, "feed/trade.BinanceUM_Perp_BTCUSDT")
			tdKey := state.TDDemandKey("td-jp-1", id, 7)
			until(t, 20*time.Second, "the new session is invalid_spec", func() error {
				st, ok := kvOf(t, ctx, srv, sessKey)
				if !ok {
					return errors.New("assignment missing")
				}
				var d statev1.SessionDemand
				mustProto(t, st.val, &d)
				if d.GetEndReason() != "invalid_spec" {
					return fmt.Errorf("reason %q", d.GetEndReason())
				}
				return nil
			})
			if present(t, ctx, srv, feedKey) || present(t, ctx, srv, tdKey) {
				t.Fatal("a retired provider was assigned")
			}
		})
	}
}
