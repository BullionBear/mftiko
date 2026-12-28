package state

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// Put, Delete and Txn write behind the term's fence: the lease must still be held at its epoch (PROTOCOL §3.2 W2). If it
// is not, another agent has taken over or the lease ran out: the term ends with ErrSuperseded and the write is not
// retried (the agent exits and systemd restarts it). The only other write path is APIWriter, for the API server, which
// does not campaign (W10, E10-D042): Store otherwise hands out readers only.
//
// They also enforce W1 (PROTOCOL §3.2, the writer column of §3.1): a term puts and deletes only keys its agent is
// the writer of, so it cannot touch another agent's or the API's keys. The store refuses the same by role (StoreRoles);
// here a mistake shows before it leaves the process. Of its own keys, the incarnations and the AgentRecord are left to
// Incarnations and PutRecord. Reads (gets and compares) may name the key of any known instance.

// Put writes key behind the fence.
func (t *Term) Put(ctx context.Context, key, val string) error {
	_, err := t.Txn(ctx, nil, []kv.Op{kv.OpPut(key, val)}, nil)
	return err
}

// Delete deletes key behind the fence, or a range (kv.WithPrefix), which must lie within one of the agent's writable
// prefixes.
func (t *Term) Delete(ctx context.Context, key string, opts ...kv.OpOption) error {
	_, err := t.Txn(ctx, nil, []kv.Op{kv.OpDelete(key, opts...)}, nil)
	return err
}

// Txn runs If(cmps) Then(then) Else(els) behind the fence. Succeeded says whether cmps held.
// Every key in cmps, then and els must belong to a known instance, and every put and delete must be the agent's to
// write (W1), else ErrNotWriter. Both are checked before any I/O.
func (t *Term) Txn(ctx context.Context, cmps []kv.Cmp, then, els []kv.Op) (*kv.TxnResponse, error) {
	return t.txn(ctx, writeScope{plane: t.plane, inst: t.inst}, cmps, then, els)
}

// txn is Txn with the writable areas given by scope.
func (t *Term) txn(ctx context.Context, scope writeScope, cmps []kv.Cmp, then, els []kv.Op) (*kv.TxnResponse, error) {
	if err := t.Err(); err != nil {
		return nil, err
	}
	if err := checkTxn(t.st.topo, scope, cmps, then, els); err != nil {
		return nil, err
	}
	bctx, release := t.bind(ctx)
	defer release()
	resp, err := t.st.c.Txn(bctx, kv.Txn{Fence: &kv.Fence{Inst: t.inst, Epoch: t.epoch}, If: cmps, Then: then, Else: els})
	switch {
	case errors.Is(err, kv.ErrFenced):
		t.end(fmt.Errorf("%w: %w", ErrSuperseded, err))
		return nil, t.Err() // the first cause, if the term had ended meanwhile
	case err != nil:
		return nil, t.cause(fmt.Errorf("state: %w", err))
	}
	return resp, nil
}

// checkTxn checks that a txn names only keys of known instances, at least one, and that every put and delete lies in
// scope.
func checkTxn(topo Topology, scope scope, cmps []kv.Cmp, then, els []kv.Op) error {
	if len(cmps)+len(then)+len(els) == 0 {
		return fmt.Errorf("%w: txn touches no key", ErrBadKey)
	}
	for _, c := range cmps {
		if err := checkKey(topo, c.Key(), ""); err != nil {
			return err
		}
	}
	for _, op := range slices.Concat(then, els) {
		if err := checkKey(topo, op.Key(), op.RangeEnd()); err != nil {
			return err
		}
		if !op.IsGet() {
			if err := scope.check(op.Key(), op.RangeEnd(), op.IsDelete()); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkKey checks one key, or the range [key, end) when end is set. A range must stay inside its instance's subtree:
// past it lie other instances.
func checkKey(topo Topology, key, end string) error {
	if inst, ok := RetiredInstance(key); ok {
		// One exact key. It is not a prefix, and a range would walk into the next instance's (E12-D033).
		if end != "" {
			return fmt.Errorf("%w: %q is one key, not a range", ErrBadKey, key)
		}
		_, err := topo.RegionOf(inst)
		return err
	}
	p, inst, err := Owner(key)
	if err != nil {
		return err
	}
	if _, err := topo.RegionOf(inst); err != nil {
		return err
	}
	if end > kv.PrefixEnd(instPrefix(p, inst)) {
		return fmt.Errorf("%w: [%q, %q) leaves %s", ErrBadRange, key, end, instPrefix(p, inst))
	}
	return nil
}

// within reports that key, or the range [key, end), lies under prefix.
func within(prefix, key, end string) bool {
	return strings.HasPrefix(key, prefix) && end <= kv.PrefixEnd(prefix)
}

// scope is what a writer may put and delete. del tells a delete from a put: the API may delete keys it may not put
// (E10-D040, E10-D042).
type scope interface {
	check(key, end string, del bool) error
}

// writeScope is what a term of (plane, inst) may put and delete: the rows of PROTOCOL §3.1 whose writer is that
// agent or the controller (W1).
// Two of its keys have a writer of their own: incarnation keys are written only through Incarnations (W6), the
// AgentRecord only through PutRecord, which goes with the lease (W7). Each of those writes its kind alone, and
// Term.Put, Delete and Txn write neither.
type writeScope struct {
	plane        Plane
	inst         string
	incarnations bool
	record       bool
}

// areas are the writable prefixes and exact keys of the scope that fall under the instance (p, inst) a key
// belongs to.
func (w writeScope) areas(p Plane, inst string) (prefixes, exact []string) {
	own := p == w.plane && inst == w.inst
	if w.plane == PlaneCtl && w.inst != ControllerInstance {
		return nil, nil // Campaign refuses any other name; a scope that has one writes nothing
	}
	switch {
	case w.incarnations:
		if own && w.plane.agent() {
			prefixes = []string{IncarnationPrefix(w.plane, w.inst)}
		}
	case w.record:
		if own {
			exact = []string{AgentKey(w.plane, w.inst)}
		}
	case w.plane == PlaneCtl:
		if p.agent() {
			// Every agent instance's demands: the controller is their only writer (PROTOCOL §3.3).
			prefixes = []string{DemandPrefix(p, inst)}
		}
	case own:
		prefixes = []string{WorkerStatusPrefix(w.plane, w.inst)}
		switch w.plane {
		case PlaneSTS:
			prefixes = append(prefixes, SessionStatusPrefix(w.inst))
		case PlaneMD:
			prefixes = append(prefixes, MDAckPrefix(w.inst), SelectorPrefix(w.inst), PlacementPrefix(w.inst))
		case PlaneTD:
			prefixes = append(prefixes, TDAckPrefix(w.inst), ScopePrefix(w.inst))
			exact = []string{PubkeyKey(w.inst)}
		}
	}
	return prefixes, exact
}

// check is nil if the put or delete of key, or of the range [key, end), lies within one writable area. Exact
// keys take no range. A term may put whatever it may delete, so del does not matter here.
func (w writeScope) check(key, end string, _ bool) error {
	p, inst, err := Owner(key)
	if err != nil {
		return err
	}
	prefixes, exact := w.areas(p, inst)
	if end == "" && slices.Contains(exact, key) {
		return nil
	}
	if slices.ContainsFunc(prefixes, func(pre string) bool { return within(pre, key, end) }) {
		return nil
	}
	via := ""
	switch {
	case w.incarnations:
		via = " through Incarnations"
	case w.record:
		via = " through PutRecord"
	case p == w.plane && inst == w.inst && key == AgentKey(p, inst):
		via = ": the AgentRecord goes with the lease; PutRecord writes it and Close drops it"
	}
	if end != "" {
		return fmt.Errorf("%w: %s/%s may not delete [%q, %q)%s", ErrNotWriter, w.plane, w.inst, key, end, via)
	}
	return fmt.Errorf("%w: %s/%s may not write %q%s", ErrNotWriter, w.plane, w.inst, key, via)
}
