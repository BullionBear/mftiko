package controller_test

import (
	"slices"
	"testing"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/controller"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func deleteKeys(t *testing.T, got []controller.Delete) []string {
	t.Helper()
	out := make([]string, len(got))
	prev := ""
	for i, d := range got {
		if d.Key <= prev {
			t.Fatalf("deletes not strictly sorted: %v", got)
		}
		prev = d.Key
		out[i] = d.Key
	}
	return out
}

func wantKeys(t *testing.T, got []controller.Delete, want ...string) {
	t.Helper()
	slices.Sort(want)
	if !slices.Equal(deleteKeys(t, got), want) {
		t.Fatalf("deletes %v, want %v", deleteKeys(t, got), want)
	}
}

func addDemand(v *controller.View, key, inst, plane, session string) {
	v.Demands[key] = controller.Demand{
		Key: key, Instance: inst, Plane: plane, Session: session,
		Value: &statev1.DemandEntry{},
	}
}

// endedView is a terminal session with one demand in tw and one in jp, and
// its assignment. worker and agent say whether those keys are present.
func endedView(phase statev1.Phase, worker, agent bool) (controller.View, []string) {
	v := openView()
	sess := controller.Session{
		ID: sessID, Instance: stsInst,
		Spec: sampleSpec(), SpecRev: specRev,
		Status: &statev1.SessionStatus{Phase: phase},
		Demand: &statev1.SessionDemand{
			Desired: sessionv1.DesiredState_DESIRED_STATE_RUNNING, IssuedAtNs: 1,
		},
	}
	if worker {
		sess.Worker = &controller.Worker{
			Key:      state.WorkerStatusKey(state.PlaneSTS, stsInst, state.WorkerHash("sts/"+sessID)),
			Instance: stsInst, Hash: state.WorkerHash("sts/" + sessID), Session: sessID,
		}
	}
	if agent {
		v.Agents[stsInst] = controller.Agent{
			Instance: stsInst, Plane: "sts",
			Record: &statev1.AgentRecord{Epoch: 1},
		}
	}
	twKey := state.MDDemandKey("md-tw-1", sessID, "select/near")
	jpKey := state.MDDemandKey("md-jp-1", sessID, "feed/x")
	addDemand(&v, twKey, "md-tw-1", "md", sessID)
	addDemand(&v, jpKey, "md-jp-1", "md", sessID)
	v.Sessions[controller.SessionRef(stsInst, sessID)] = sess
	return v, []string{twKey, jpKey}
}

func TestLifecycleWaitsWhileWorkerRemains(t *testing.T) {
	for _, agent := range []bool{true, false} {
		v, _ := endedView(statev1.Phase_PHASE_DONE, true, agent)
		if got := controller.Lifecycle(v, true); len(got) != 0 {
			t.Fatalf("agent %v deletes %v", agent, got)
		}
	}
}

func TestLifecycleRemovesDemandsBeforeAssignment(t *testing.T) {
	for _, phase := range []statev1.Phase{statev1.Phase_PHASE_DONE, statev1.Phase_PHASE_FAILED} {
		v, demands := endedView(phase, false, false)
		wantKeys(t, controller.Lifecycle(v, false), demands...)

		// The same view a round later, after those deletes have been listed.
		v.Demands = map[string]controller.Demand{}
		wantKeys(t, controller.Lifecycle(v, false), state.SessionDemandKey(stsInst, sessID))
	}
}

func TestLifecycleUndecodableBlocksRemoval(t *testing.T) {
	v, _ := endedView(statev1.Phase_PHASE_DONE, false, true)
	v.Demands = map[string]controller.Demand{}
	workerKey := state.WorkerStatusKey(state.PlaneSTS, stsInst, state.WorkerHash("sts/"+sessID))
	v.Undecodable = []string{workerKey}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("undecodable worker counted as gone: %v", got)
	}

	v.Undecodable = []string{state.MDDemandKey("md-jp-1", sessID, "feed/hidden")}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("assignment deleted over an undecodable demand: %v", got)
	}
}

func TestLifecycleOneLiveInstanceKeepsDemands(t *testing.T) {
	v, demands := endedView(statev1.Phase_PHASE_DONE, false, true)
	v.Sessions[controller.SessionRef("sts-jp-1", sessID)] = controller.Session{
		ID: sessID, Instance: "sts-jp-1",
		Spec:   sampleSpec(),
		Status: &statev1.SessionStatus{Phase: statev1.Phase_PHASE_RUNNING},
		Demand: &statev1.SessionDemand{IssuedAtNs: 1},
	}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("a live instance lost its demands: %v (keys %v)", got, demands)
	}
}

func TestLifecycleRunningSessionIsKept(t *testing.T) {
	v, _ := endedView(statev1.Phase_PHASE_RUNNING, false, true)
	extra := state.MDDemandKey("md-jp-1", sessID, "feed/extra")
	addDemand(&v, extra, "md-jp-1", "md", sessID)
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("a running session was reduced: %v", got)
	}
}

func TestLifecycleOrphanOnFullResync(t *testing.T) {
	const id = "nope"
	v := openView()
	jpKey := state.MDDemandKey("md-jp-1", id, "feed/x")
	twKey := state.MDDemandKey("md-tw-1", id, "feed/y")
	addDemand(&v, jpKey, "md-jp-1", "md", id)
	addDemand(&v, twKey, "md-tw-1", "md", id)

	if got := controller.Lifecycle(v, false); len(got) != 0 {
		t.Fatalf("orphan deleted on a notify round: %v", got)
	}
	wantKeys(t, controller.Lifecycle(v, true), jpKey, twKey)
}

func TestLifecycleWorkerListedOnTheInstanceBlocks(t *testing.T) {
	v, _ := endedView(statev1.Phase_PHASE_DONE, false, true)
	hash := state.WorkerHash("sts/" + sessID)
	v.Workers[state.WorkerStatusKey(state.PlaneSTS, stsInst, hash)] = controller.Worker{
		Instance: stsInst, Hash: hash, Session: sessID,
	}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("worker present only in the workers map: %v", got)
	}
}

func TestLifecycleOrphanRespectsExistingSession(t *testing.T) {
	const id = "nope"
	v := openView()
	key := state.MDDemandKey("md-jp-1", id, "feed/x")
	addDemand(&v, key, "md-jp-1", "md", id)

	v.Sessions[controller.SessionRef(stsInst, id)] = controller.Session{
		ID: id, Instance: stsInst,
		Spec: &sessionv1.SessionSpec{Name: "s"},
	}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("demand of a spec-only session deleted: %v", got)
	}

	delete(v.Sessions, controller.SessionRef(stsInst, id))
	v.Undecodable = []string{state.SessionSpecKey(stsInst, id)}
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("demand deleted over an undecodable spec: %v", got)
	}

	v.Undecodable = nil
	wantKeys(t, controller.Lifecycle(v, true), key)
}

func TestLifecycleAssignmentWithoutDemands(t *testing.T) {
	v := openView()
	v.Sessions[controller.SessionRef(stsInst, sessID)] = controller.Session{
		ID: sessID, Instance: stsInst,
		Status: &statev1.SessionStatus{Phase: statev1.Phase_PHASE_FAILED},
		Demand: &statev1.SessionDemand{EndReason: "invalid_spec", IssuedAtNs: 1},
	}
	wantKeys(t, controller.Lifecycle(v, false), state.SessionDemandKey(stsInst, sessID))
}

func TestLifecycleRetiredSTSReleasesWhileWorkerRemains(t *testing.T) {
	v, demands := endedView(statev1.Phase_PHASE_RUNNING, true, true)
	if got := controller.Lifecycle(v, true); len(got) != 0 {
		t.Fatalf("without the marker: %v", got)
	}
	v.Retired = map[string]struct{}{stsInst: {}}
	wantKeys(t, controller.Lifecycle(v, false), demands...)
	v.Demands = map[string]controller.Demand{}
	wantKeys(t, controller.Lifecycle(v, false), state.SessionDemandKey(stsInst, sessID))
}

func TestLifecycleDoesNotNameForeignKeys(t *testing.T) {
	v, demands := endedView(statev1.Phase_PHASE_DONE, false, true)
	ack := state.MDAckKey("md-tw-1", sessID, "select/near")
	v.Acks[ack] = controller.Ack{Key: ack, Session: sessID}
	for _, key := range deleteKeys(t, controller.Lifecycle(v, true)) {
		for _, foreign := range []string{
			state.SessionSpecKey(stsInst, sessID),
			state.SessionStatusKey(stsInst, sessID),
			ack,
			state.WorkerStatusKey(state.PlaneSTS, stsInst, state.WorkerHash("sts/"+sessID)),
		} {
			if key == foreign {
				t.Fatalf("deleted %s", key)
			}
		}
		if !slices.Contains(demands, key) {
			t.Fatalf("unexpected key %s", key)
		}
	}
}
