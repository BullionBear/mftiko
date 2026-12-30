package agent

import (
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// shared is the one Postgres of these tests, each of which takes a store of its own on it.
var shared kvtest.Shared

// testInst is the STS instance under test.
const testInst = "sts-tw-1"

// openStore is a store of the test's own, with the roles of testInst and the controller, and its history.
func openStore(t *testing.T) (*env, state.Topology) {
	t.Helper()
	s := shared.Take(t)
	topo := state.Topology{Instances: map[string]string{testInst: "tw", state.ControllerInstance: "tw"}}
	roles, err := state.StoreRoles(topo, map[string]state.Plane{testInst: state.PlaneSTS})
	if err != nil {
		t.Fatal(err)
	}
	s.Apply(t, roles)
	return &env{t: t, s: s, root: s.Client(t), history: s.Record(t)}, topo
}
