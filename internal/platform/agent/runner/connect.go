package runner

import (
	"context"
	"fmt"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/internal/platform/state"
)

// Connect is how an agent joins the control plane: the store, as its own role (dsn), and the term it wins there (E1-05). On error
// nothing is held. The caller closes the term, then the store.
func Connect(ctx context.Context, topo state.Topology, p state.Plane, inst, dsn string,
	opt state.TermOptions, log *zerolog.Logger) (*state.Store, *state.Term, error) {
	if p == state.PlaneCtl {
		return nil, nil, fmt.Errorf("agent: %s is the controller, not an agent", inst)
	}
	st, err := state.NewStore(topo, dsn, log)
	if err != nil {
		return nil, nil, err
	}
	// Before campaign, so a retired name never takes an epoch or writes an AgentRecord (E12-D036).
	retired, err := state.InstanceRetired(ctx, st, inst)
	if err != nil {
		st.Close()
		return nil, nil, err
	}
	if retired {
		st.Close()
		return nil, nil, fmt.Errorf("%w: %s", state.ErrRetired, inst)
	}
	term, err := state.Campaign(ctx, st, p, inst, opt)
	if err != nil {
		st.Close()
		return nil, nil, err
	}
	return st, term, nil
}
