package runner

import (
	"errors"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func TestConnectRefusesRetiredName(t *testing.T) {
	ctx := t.Context()
	s := kvtest.Start(t)
	const inst = "sts-tw-1"
	topo := state.Topology{
		Instances: map[string]string{state.ControllerInstance: "tw", inst: "tw"},
	}
	planes := map[string]state.Plane{inst: state.PlaneSTS}
	roles, err := state.StoreRoles(topo, planes)
	if err != nil {
		t.Fatal(err)
	}
	root := s.Client(t)
	s.Apply(t, roles)
	if _, err := root.Put(ctx, state.RetiredKey(inst), inst); err != nil {
		t.Fatal(err)
	}
	cl, term, err := Connect(ctx, topo, state.PlaneSTS, inst, s.DSNAs(inst), state.TermOptions{ID: "retire-a"}, nil)
	if !errors.Is(err, state.ErrRetired) || cl != nil || term != nil {
		t.Fatalf("connect cl=%v term=%v err=%v", cl != nil, term != nil, err)
	}
	var terms int
	if err := s.Conn(t).QueryRow(ctx, `SELECT count(*) FROM cp.lease WHERE inst = $1`, inst).Scan(&terms); err != nil || terms > 0 {
		t.Fatalf("%d terms: %v", terms, err)
	}
	resp, err := root.Get(ctx, state.AgentKey(state.PlaneSTS, inst))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Kvs) != 0 {
		t.Fatal("the record was written")
	}
}

// A role whose permissions are not those of this release cannot tell whether its name is retired, and does not start.
func TestConnectRefusesWhatItCannotRead(t *testing.T) {
	s := kvtest.Start(t)
	const inst = "sts-tw-1"
	s.Apply(t, []kv.Role{{Name: inst}})
	topo := state.Topology{Instances: map[string]string{inst: "tw"}}
	cl, term, err := Connect(t.Context(), topo, state.PlaneSTS, inst, s.DSNAs(inst), state.TermOptions{ID: "a"}, nil)
	if !errors.Is(err, kv.ErrDenied) || cl != nil || term != nil {
		t.Fatalf("connect cl=%v term=%v err=%v", cl != nil, term != nil, err)
	}
}
