package state

import (
	"fmt"
	"maps"
	"slices"
)

// Topology is the deployment: the one store, and the instances (E25-D002). A process loads it from the file every
// service shares.
type Topology struct {
	Endpoints []string          `json:"endpoints"` // the store's addresses
	Instances map[string]string `json:"instances"` // instance -> region, a label that says where it runs
}

// Validate checks that the store has at least one endpoint, and that every instance has a valid name (PROTOCOL §2) and
// a region. The region is never parsed out of the instance name: the {plane}-{region}-{n} convention is not enforced.
func (t Topology) Validate() error {
	if len(t.Endpoints) == 0 {
		return fmt.Errorf("%w: no endpoints", ErrBadTopology)
	}
	if slices.Contains(t.Endpoints, "") {
		return fmt.Errorf("%w: an empty endpoint", ErrBadTopology)
	}
	for _, inst := range slices.Sorted(maps.Keys(t.Instances)) {
		if !instanceName.MatchString(inst) {
			return fmt.Errorf("%w: bad instance name %q", ErrBadTopology, inst)
		}
		if t.Instances[inst] == "" {
			return fmt.Errorf("%w: instance %s has no region", ErrBadTopology, inst)
		}
	}
	return nil
}

// Regions are the regions the instances run in, sorted.
func (t Topology) Regions() []string {
	return slices.Compact(slices.Sorted(maps.Values(t.Instances)))
}

// RegionOf is the region an instance runs in.
func (t Topology) RegionOf(inst string) (string, error) {
	r, ok := t.Instances[inst]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownInstance, inst)
	}
	return r, nil
}

func (t Topology) clone() Topology {
	c := Topology{Endpoints: slices.Clone(t.Endpoints), Instances: maps.Clone(t.Instances)}
	if c.Instances == nil {
		c.Instances = map[string]string{}
	}
	return c
}
