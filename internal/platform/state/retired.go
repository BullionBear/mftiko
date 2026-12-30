package state

import (
	"context"
	"fmt"
)

// InstanceRetired reports whether the store holds /retired/{inst} (E12-D036). An error is not "not retired": the agent
// must not campaign while it cannot tell.
func InstanceRetired(ctx context.Context, st *Store, inst string) (bool, error) {
	if _, err := st.topo.RegionOf(inst); err != nil {
		return false, err
	}
	resp, err := st.c.Get(ctx, RetiredKey(inst))
	if err != nil {
		return false, fmt.Errorf("state: retired %s: %w", inst, err)
	}
	return len(resp.Kvs) > 0, nil
}
