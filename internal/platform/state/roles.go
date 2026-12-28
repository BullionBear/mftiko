package state

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// StoreRoles derives the store's roles from the deployment's instances, following the writer column of PROTOCOL §3.1, so
// that the store itself enforces W1 (E25-D009). planes gives the plane of every instance in topo except
// ControllerInstance. A role is named like its instance; they come sorted by name.
//
//   - An agent reads its whole instance prefix and its exact /retired/{inst}, and writes its own keys: the AgentRecord,
//     WorkerStatus, incarnations, and per plane the session status (STS), acks (MD, TD), the scopes and the exact
//     public key (TD), selector states and placements (MD). It writes no demand and nothing of another instance. It
//     never deletes a scope (E21-D067), which the store cannot tell from writing one.
//   - The controller reads everything and writes its AgentRecord and the demands of every agent instance (§3.3).
//   - The API server is not here: it connects as the owner of the store, whom the store does not check. Its scope is
//     APIWriter's (E10-D042).
func StoreRoles(topo Topology, planes map[string]Plane) ([]kv.Role, error) {
	if err := topo.Validate(); err != nil {
		return nil, err
	}
	if _, ok := topo.Instances[ControllerInstance]; !ok {
		return nil, fmt.Errorf("%w: no %s instance", ErrBadTopology, ControllerInstance)
	}
	for inst := range planes {
		if _, ok := topo.Instances[inst]; !ok {
			return nil, fmt.Errorf("%w: plane given for %s, which is not in the topology", ErrBadTopology, inst)
		}
	}
	prefix := func(p string, write bool) kv.Permission {
		return kv.Permission{Key: p, RangeEnd: kv.PrefixEnd(p), Write: write}
	}
	ctl := kv.Role{Name: ControllerInstance, Permissions: []kv.Permission{
		prefix(Root+"/", false), {Key: AgentKey(PlaneCtl, ControllerInstance), Write: true},
	}}
	var roles []kv.Role
	for _, inst := range slices.Sorted(maps.Keys(topo.Instances)) {
		if inst == ControllerInstance {
			continue
		}
		p, ok := planes[inst]
		if !ok || !p.agent() {
			return nil, fmt.Errorf("%w: instance %s has plane %q, want sts, md or td", ErrBadTopology, inst, p)
		}
		ctl.Permissions = append(ctl.Permissions, prefix(DemandPrefix(p, inst), true))
		perms := []kv.Permission{
			prefix(instPrefix(p, inst), false),
			{Key: RetiredKey(inst)},
			{Key: AgentKey(p, inst), Write: true},
			prefix(WorkerStatusPrefix(p, inst), true),
			prefix(IncarnationPrefix(p, inst), true),
		}
		switch p {
		case PlaneSTS:
			perms = append(perms, prefix(SessionStatusPrefix(inst), true))
		case PlaneMD:
			perms = append(perms, prefix(MDAckPrefix(inst), true), prefix(SelectorPrefix(inst), true), prefix(PlacementPrefix(inst), true))
		case PlaneTD:
			perms = append(perms, prefix(TDAckPrefix(inst), true), prefix(ScopePrefix(inst), true), kv.Permission{Key: PubkeyKey(inst), Write: true})
		}
		roles = append(roles, kv.Role{Name: inst, Permissions: perms})
	}
	roles = append(roles, ctl)
	slices.SortFunc(roles, func(a, b kv.Role) int { return cmp.Compare(a.Name, b.Name) })
	return roles, nil
}
