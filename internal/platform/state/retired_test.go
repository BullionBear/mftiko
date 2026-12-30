package state

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

func TestRetiredKey(t *testing.T) {
	topo := someInstances()
	key := RetiredKey("sts-tw-1")
	err := checkTxn(topo, apiScope{},
		[]kv.Cmp{kv.Compare(kv.Version(AgentKey(PlaneSTS, "sts-tw-1")), "=", 0)},
		[]kv.Op{kv.OpPut(key, "sts-tw-1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkTxn(topo, apiScope{}, nil, []kv.Op{kv.OpDelete(key)}, nil); !errors.Is(err, ErrNotWriter) {
		t.Fatalf("delete %v", err)
	}
	if err := checkTxn(topo, apiScope{}, nil, []kv.Op{kv.OpDelete(key, kv.WithPrefix())}, nil); !errors.Is(err, ErrBadKey) {
		t.Fatalf("range %v", err)
	}
	if err := checkTxn(topo, apiScope{}, nil, []kv.Op{kv.OpPut(RetiredKey("sts-nope"), "sts-nope")}, nil); !errors.Is(err, ErrUnknownInstance) {
		t.Fatalf("unknown %v", err)
	}
	if _, ok := SessionOf(key); ok {
		t.Fatal("a retirement key named a session")
	}
	if _, ok := RetiredInstance(RetiredPrefix); ok {
		t.Fatal("the prefix is an instance")
	}
	if _, ok := RetiredInstance(key + "/extra"); ok {
		t.Fatal("a longer key is an instance")
	}

	prefixes := RetireCleanTargets(PlaneSTS, "sts-tw-1")
	if !slices.Contains(prefixes, SessionStatusPrefix("sts-tw-1")) || !slices.Contains(prefixes, IncarnationPrefix(PlaneSTS, "sts-tw-1")) {
		t.Fatalf("sts targets %v", prefixes)
	}
	for _, key := range prefixes {
		if strings.Contains(key, "/spec/") || strings.Contains(key, "/demand/") || strings.Contains(key, "/account/") || strings.Contains(key, "/retired/") {
			t.Fatalf("sts clean includes %s", key)
		}
	}
	mdPre := RetireCleanTargets(PlaneMD, "md-tw-1")
	if !slices.Contains(mdPre, MDAckPrefix("md-tw-1")) || slices.Contains(mdPre, DemandPrefix(PlaneMD, "md-tw-1")) {
		t.Fatalf("md targets %v", mdPre)
	}
	tdPre := RetireCleanTargets(PlaneTD, "td-tw-1")
	if !slices.Contains(tdPre, TDAckPrefix("td-tw-1")) || slices.Contains(tdPre, AccountPrefix("td-tw-1")) || slices.Contains(tdPre, ScopePrefix("td-tw-1")) {
		t.Fatalf("td targets %v", tdPre)
	}
	if pre := RetireCleanTargets(PlaneCtl, ControllerInstance); pre != nil {
		t.Fatalf("controller %v", pre)
	}
}

func TestInstanceRetired(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "md-tw-1", "md-tw-2")
	st := newStore(t, s, topo, "md-tw-1")
	if yes, err := InstanceRetired(ctx, st, "md-tw-1"); yes || err != nil {
		t.Fatalf("before: %v, %v", yes, err)
	}
	if _, err := s.Client(t).Put(ctx, RetiredKey("md-tw-1"), "md-tw-1"); err != nil {
		t.Fatal(err)
	}
	if yes, err := InstanceRetired(ctx, st, "md-tw-1"); !yes || err != nil {
		t.Fatalf("after: %v, %v", yes, err)
	}
	// An agent that cannot tell does not go on as if it were not retired.
	if _, err := InstanceRetired(ctx, st, "md-tw-2"); !errors.Is(err, kv.ErrDenied) {
		t.Fatalf("another instance: %v", err)
	}
	if _, err := InstanceRetired(ctx, st, "md-kr-1"); !errors.Is(err, ErrUnknownInstance) {
		t.Fatalf("unknown instance: %v", err)
	}
}
