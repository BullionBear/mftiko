package state

import (
	"slices"
	"strings"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// The roles are the writer column of PROTOCOL §3.1: for every key there, who may write it.
func TestStoreRoles(t *testing.T) {
	topo := Topology{Endpoints: []string{"x"}, Instances: map[string]string{
		ControllerInstance: "tw", "md-1": "tw", "md-10": "tw", "td-1": "tw", "sts-1": "jp",
	}}
	planes := map[string]Plane{"md-1": PlaneMD, "md-10": PlaneMD, "td-1": PlaneTD, "sts-1": PlaneSTS}
	roles, err := StoreRoles(topo, planes)
	if err != nil {
		t.Fatal(err)
	}
	may := func(role, key string, write bool) bool {
		i := slices.IndexFunc(roles, func(r kv.Role) bool { return r.Name == role })
		if i < 0 {
			t.Fatalf("no role %s", role)
		}
		return slices.ContainsFunc(roles[i].Permissions, func(p kv.Permission) bool {
			return (p.Write || !write) && (p.Key == key || p.RangeEnd != "" && p.Key <= key && key < p.RangeEnd)
		})
	}
	names := []string{ControllerInstance, "md-1", "md-10", "sts-1", "td-1"}
	for key, writer := range map[string]string{
		SessionSpecKey("sts-1", "s"):            "", // the API server's
		SessionDemandKey("sts-1", "s"):          ControllerInstance,
		SessionStatusKey("sts-1", "s"):          "sts-1",
		AccountKey("td-1", 1):                   "",
		PubkeyKey("td-1"):                       "td-1",
		ScopeKey("td-1", 1, 2):                  "td-1",
		MDDemandKey("md-1", "s", "feed/x"):      ControllerInstance,
		MDDemandKey("md-10", "s", "feed/x"):     ControllerInstance,
		TDDemandKey("td-1", "s", 1):             ControllerInstance,
		MDAckKey("md-1", "s", "feed/x"):         "md-1",
		TDAckKey("td-1", "s", 1):                "td-1",
		AgentKey(PlaneMD, "md-10"):              "md-10",
		AgentKey(PlaneCtl, "controller"):        ControllerInstance,
		WorkerStatusKey(PlaneSTS, "sts-1", "h"): "sts-1",
		IncarnationKey(PlaneTD, "td-1", "h"):    "td-1",
		SelectorKey("md-1", "h"):                "md-1",
		PlacementKey("md-1", "h"):               "md-1",
		RetiredKey("md-1"):                      "",
	} {
		for _, name := range names {
			if got := may(name, key, true); got != (name == writer) {
				t.Errorf("%s writes %s: %v", name, key, got)
			}
			inst, retired := RetiredInstance(key)
			if !retired {
				_, inst, _ = Owner(key)
			}
			if got := may(name, key, false); got != (name == ControllerInstance || name == inst) {
				t.Errorf("%s reads %s: %v", name, key, got)
			}
		}
	}

	delete(planes, "md-1")
	if _, err := StoreRoles(topo, planes); err == nil || !strings.Contains(err.Error(), "md-1") {
		t.Errorf("an instance without a plane: %v", err)
	}
	planes["md-2"] = PlaneMD
	if _, err := StoreRoles(topo, planes); err == nil {
		t.Error("a plane without an instance")
	}
	delete(topo.Instances, ControllerInstance)
	if _, err := StoreRoles(topo, planes); err == nil {
		t.Error("no controller")
	}
}
