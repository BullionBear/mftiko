package daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/controller"
	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

func putProto(t *testing.T, ctx context.Context, srv *etcdtest.Server, key string, m proto.Message) {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client(t, srv).Put(ctx, key, string(b)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func mixedTopo(srv *etcdtest.Server) (state.Topology, map[string]state.Plane) {
	topo := state.Topology{
		Endpoints: srv.Endpoints(),
		Instances: map[string]string{
			state.ControllerInstance: "tw",
			"sts-tw-1":               "tw",
			"md-tw-1":                "tw",
			"md-jp-1":                "jp",
			"td-jp-1":                "jp",
		},
	}
	planes := map[string]state.Plane{
		"sts-tw-1": state.PlaneSTS,
		"md-tw-1":  state.PlaneMD,
		"md-jp-1":  state.PlaneMD,
		"td-jp-1":  state.PlaneTD,
	}
	return topo, planes
}

// What every instance writes shows up in the one view.
func TestView(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo, planes := mixedTopo(srv)
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)

	const sess = "abc123"
	specKey := state.SessionSpecKey("sts-tw-1", sess)
	// ENDED so derivation leaves this fixture assignment alone (E13-D026).
	putProto(t, ctx, srv, specKey, &sessionv1.SessionSpec{
		Name: "s", DesiredState: sessionv1.DesiredState_DESIRED_STATE_ENDED,
	})
	putProto(t, ctx, srv, state.SessionStatusKey("sts-tw-1", sess), &statev1.SessionStatus{
		Phase: statev1.Phase_PHASE_RUNNING,
	})
	putProto(t, ctx, srv, state.SessionDemandKey("sts-tw-1", sess), &statev1.SessionDemand{
		Desired: sessionv1.DesiredState_DESIRED_STATE_RUNNING, IssuedAtNs: 42,
	})
	hash := state.WorkerHash("sts/" + sess)
	putProto(t, ctx, srv, state.WorkerStatusKey(state.PlaneSTS, "sts-tw-1", hash), &statev1.WorkerStatus{Phase: "RUNNING"})
	putProto(t, ctx, srv, state.AgentKey(state.PlaneSTS, "sts-tw-1"), &statev1.AgentRecord{
		Plane: "sts", Instance: "sts-tw-1", Epoch: 1,
	})
	if _, err := client(t, srv).Put(ctx, state.EpochKey(state.PlaneSTS, "sts-tw-1"), "00000000000000000001"); err != nil {
		t.Fatal(err)
	}

	mdKey := state.MDDemandKey("md-jp-1", sess, "feed/book.BTCUSDT")
	putProto(t, ctx, srv, mdKey, &statev1.DemandEntry{Target: &statev1.DemandEntry_Feed{Feed: "book.BTCUSDT"}})
	ackKey := state.MDAckKey("md-jp-1", sess, "feed/book.BTCUSDT")
	putProto(t, ctx, srv, ackKey, &statev1.EntryStatus{
		State: statev1.EntryState_ENTRY_STATE_READY, Reason: "up",
	})
	orphan := state.MDAckKey("md-jp-1", sess, "feed/orphan")
	putProto(t, ctx, srv, orphan, &statev1.EntryStatus{State: statev1.EntryState_ENTRY_STATE_PENDING})
	putProto(t, ctx, srv, state.AgentKey(state.PlaneMD, "md-jp-1"), &statev1.AgentRecord{
		Plane: "md", Instance: "md-jp-1", Epoch: 2,
	})
	tdKey := state.TDDemandKey("td-jp-1", sess, 7)
	putProto(t, ctx, srv, tdKey, &statev1.DemandEntry{Target: &statev1.DemandEntry_ApiId{ApiId: 7}})

	until(t, 20*time.Second, "both regions show the writes", func() error {
		v := c.View()
		got := v.Sessions[controller.SessionRef("sts-tw-1", sess)]
		if got.Spec.GetName() != "s" || got.SpecRev == 0 ||
			got.Demand.GetIssuedAtNs() != 42 || got.Status.GetPhase() != statev1.Phase_PHASE_RUNNING ||
			got.Worker == nil || got.Worker.LastKnown || got.Worker.Hash != hash {
			return fmt.Errorf("session %+v worker %+v", got, got.Worker)
		}
		md := v.Demands[mdKey]
		if md.Instance != "md-jp-1" || md.Entry != "feed/book.BTCUSDT" || md.Value.GetFeed() != "book.BTCUSDT" {
			return fmt.Errorf("md %+v", md)
		}
		ack := v.Acks[ackKey]
		if ack.LastKnown || ack.Value.GetReason() != "up" {
			return fmt.Errorf("ack %+v", ack)
		}
		if _, ok := v.Acks[orphan]; ok {
			return errors.New("ack without a demand entered the view")
		}
		td := v.Demands[tdKey]
		if td.Plane != string(state.PlaneTD) || td.Value.GetApiId() != 7 {
			return fmt.Errorf("td %+v", td)
		}
		if !v.Fresh() || v.Rev == 0 {
			return fmt.Errorf("rev %d synced %v stale %v", v.Rev, v.Synced, v.Stale)
		}
		if v.Agents["sts-tw-1"].Record.GetEpoch() != 1 || v.Agents["md-jp-1"].Record == nil {
			return fmt.Errorf("agents %+v", v.Agents)
		}
		for _, k := range v.Undecodable {
			if k == state.EpochKey(state.PlaneSTS, "sts-tw-1") {
				return errors.New("epoch listed as undecodable")
			}
		}
		return nil
	})
}

// The provider's ack stays in the view, marked last-known, after its AgentRecord disappears.
func TestAckLastKnownWhenAgentGone(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo := state.Topology{
		Endpoints: srv.Endpoints(),
		Instances: map[string]string{
			state.ControllerInstance: "tw",
			"md-tw-1":                "tw",
			"sts-tw-1":               "tw",
		},
	}
	planes := map[string]state.Plane{"md-tw-1": state.PlaneMD, "sts-tw-1": state.PlaneSTS}
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Planes = planes
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)

	const sess = "abc123"
	demandKey := state.MDDemandKey("md-tw-1", sess, "feed/x")
	ackKey := state.MDAckKey("md-tw-1", sess, "feed/x")
	agentKey := state.AgentKey(state.PlaneMD, "md-tw-1")
	putProto(t, ctx, srv, demandKey, &statev1.DemandEntry{Target: &statev1.DemandEntry_Feed{Feed: "x"}})
	putProto(t, ctx, srv, ackKey, &statev1.EntryStatus{State: statev1.EntryState_ENTRY_STATE_READY, Reason: "up"})
	putProto(t, ctx, srv, agentKey, &statev1.AgentRecord{Plane: "md", Instance: "md-tw-1", Epoch: 4})

	hash := state.WorkerHash("sts/" + sess)
	workerKey := state.WorkerStatusKey(state.PlaneSTS, "sts-tw-1", hash)
	stsAgent := state.AgentKey(state.PlaneSTS, "sts-tw-1")
	putProto(t, ctx, srv, state.SessionSpecKey("sts-tw-1", sess), &sessionv1.SessionSpec{Name: "s"})
	putProto(t, ctx, srv, workerKey, &statev1.WorkerStatus{Phase: "RUNNING"})
	putProto(t, ctx, srv, stsAgent, &statev1.AgentRecord{Plane: "sts", Instance: "sts-tw-1", Epoch: 5})

	until(t, 20*time.Second, "ack and worker are current", func() error {
		v := c.View()
		ack := v.Acks[ackKey]
		if ack.Value.GetReason() != "up" || ack.LastKnown {
			return fmt.Errorf("ack %+v", ack)
		}
		w := v.Sessions[controller.SessionRef("sts-tw-1", sess)].Worker
		if w == nil || w.LastKnown || w.Hash != hash {
			return fmt.Errorf("worker %+v", w)
		}
		return nil
	})
	if _, err := client(t, srv).Delete(ctx, agentKey); err != nil {
		t.Fatal(err)
	}
	if _, err := client(t, srv).Delete(ctx, stsAgent); err != nil {
		t.Fatal(err)
	}
	until(t, 20*time.Second, "ack and worker are last-known", func() error {
		v := c.View()
		ack := v.Acks[ackKey]
		if ack.Value.GetReason() != "up" || !ack.LastKnown {
			return fmt.Errorf("ack %+v", ack)
		}
		if _, ok := v.Agents["md-tw-1"]; ok {
			return errors.New("md agent still in the view")
		}
		w := v.Sessions[controller.SessionRef("sts-tw-1", sess)].Worker
		if w == nil || !w.LastKnown || w.Status.GetPhase() != "RUNNING" {
			return fmt.Errorf("worker %+v", w)
		}
		return nil
	})
}

// A value that does not decode stays out of the view, is counted, and is not deleted.
func TestUndecodableKeyIsKept(t *testing.T) {
	ctx := t.Context()
	buf := &safeBuf{}
	log := zerolog.New(buf)
	srv := etcdtest.Start(t)
	topo := topology(srv)
	// topology() has only MD instances. Add an STS instance so a spec is in scope.
	topo.Instances["sts-tw-1"] = "tw"
	planes := map[string]state.Plane{"md-tw-1": state.PlaneMD, "md-jp-1": state.PlaneMD, "sts-tw-1": state.PlaneSTS}
	applyPlanes(t, ctx, topo, planes, srv)
	cfg := config(topo, t.Name(), log)
	cfg.Planes = planes
	cfg.Resync = 20 * time.Millisecond
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)

	const sess = "abc123"
	good := state.SessionSpecKey("sts-tw-1", sess)
	bad := state.SessionSpecKey("sts-tw-1", "badkey")
	putProto(t, ctx, srv, good, &sessionv1.SessionSpec{Name: "ok"})
	if _, err := client(t, srv).Put(ctx, bad, string([]byte{0xff, 0x00})); err != nil {
		t.Fatal(err)
	}
	until(t, 20*time.Second, "the bad key is listed and the good spec is in the view", func() error {
		v := c.View()
		if v.Sessions[controller.SessionRef("sts-tw-1", sess)].Spec.GetName() != "ok" {
			return errors.New("good spec missing")
		}
		if _, ok := v.Sessions[controller.SessionRef("sts-tw-1", "badkey")]; ok {
			return errors.New("bad spec entered the view")
		}
		if !listed(v.Undecodable, bad) {
			return fmt.Errorf("undecodable %v", v.Undecodable)
		}
		if c.Stats().DecodeFailures < 1 {
			return errors.New("decode failure not counted")
		}
		return nil
	})
	marked := c.Stats().Rounds
	until(t, 10*time.Second, "later rounds still list the bad key", func() error {
		v, st := c.reading()
		if st.Rounds < marked+2 {
			return fmt.Errorf("rounds %d", st.Rounds)
		}
		if !listed(v.Undecodable, bad) {
			return errors.New("bad key left the list")
		}
		return nil
	})
	if v, ok := valueOf(t, ctx, srv, bad); !ok || v == "" {
		t.Fatal("controller deleted the undecodable key")
	}
	if !bytes.Contains([]byte(buf.String()), []byte(bad)) || !bytes.Contains([]byte(buf.String()), []byte("undecodable value")) {
		t.Fatalf("log did not warn:\n%s", buf.String())
	}

	putProto(t, ctx, srv, bad, &sessionv1.SessionSpec{Name: "recovered"})
	until(t, 20*time.Second, "a rewritten value enters the view", func() error {
		v := c.View()
		if listed(v.Undecodable, bad) {
			return errors.New("still undecodable")
		}
		if v.Sessions[controller.SessionRef("sts-tw-1", "badkey")].Spec.GetName() != "recovered" {
			return errors.New("recovered spec missing")
		}
		return nil
	})
}

// The resync timer runs the same loop when no mirror is notifying.
func TestResyncRuns(t *testing.T) {
	ctx := t.Context()
	srv := etcdtest.Start(t)
	topo := topology(srv)
	applyAuth(t, ctx, topo, srv)
	cfg := config(topo, t.Name(), testLog(t))
	cfg.Resync = 30 * time.Millisecond
	c := startAsync(t, ctx, cfg).ready(30 * time.Second)
	until(t, 5*time.Second, "a second full round", func() error {
		st := c.Stats()
		if st.Full < 2 || st.Rounds < st.Full {
			return fmt.Errorf("%+v", st)
		}
		return nil
	})
}

// waitStale waits until two rounds have seen the store stale.
func waitStale(t *testing.T, c *Controller) {
	t.Helper()
	var seen, last int
	until(t, 20*time.Second, "the view is stale", func() error {
		v, st := c.reading()
		if !v.Synced || !v.Stale {
			seen, last = 0, 0
			return fmt.Errorf("synced %v stale %v", v.Synced, v.Stale)
		}
		if st.Rounds != last {
			seen++
			last = st.Rounds
		}
		if seen < 2 {
			return fmt.Errorf("%d stale round", seen)
		}
		return nil
	})
}

func listed(keys []string, key string) bool {
	for _, k := range keys {
		if k == key {
			return true
		}
	}
	return false
}
