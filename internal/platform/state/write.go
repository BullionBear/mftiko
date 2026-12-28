package state

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Put, Delete and Txn make the write one txn conditioned on ModRevision(WriterKey) == R (PROTOCOL §3.2 W2 step 4). If the
// condition fails, another agent has taken over: the term ends with ErrSuperseded and the write is not retried (the agent
// exits and systemd restarts it). The only other write path is APIWriter, for the API server, which does not campaign
// (W10, E10-D042): Store otherwise hands out readers only.
//
// They also enforce W1 (PROTOCOL §3.2, the writer column of §3.1): a term puts and deletes only keys its agent is
// the writer of, so it can neither touch the keys fencing relies on nor another agent's or the API's keys. Of its
// own keys, the incarnations and the AgentRecord are left to Incarnations and PutRecord.
// Reads (gets and compares) may name the key of any known instance.

// Put writes key behind the writer condition. opts are put options. None of the keys Put may write is bound to a
// lease (PROTOCOL §3.1): the one that is, the AgentRecord, has PutRecord.
func (t *Term) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) error {
	if err := t.Err(); err != nil {
		return err
	}
	op, err := buildOp(func() clientv3.Op { return clientv3.OpPut(key, val, opts...) })
	if err != nil {
		return err
	}
	_, err = t.Txn(ctx, nil, []clientv3.Op{op}, nil)
	return err
}

// Delete deletes key behind the writer condition. opts are delete options, e.g. clientv3.WithPrefix; a range
// must lie within one of the agent's writable prefixes.
func (t *Term) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) error {
	if err := t.Err(); err != nil {
		return err
	}
	op, err := buildOp(func() clientv3.Op { return clientv3.OpDelete(key, opts...) })
	if err != nil {
		return err
	}
	_, err = t.Txn(ctx, nil, []clientv3.Op{op}, nil)
	return err
}

// Txn runs the caller's compares and ops behind the writer condition, as a nested txn:
//
//	If(writer rev == R) Then(Txn(If(cmps) Then(then) Else(els))) Else(Get WriterKey)
//
// It returns the inner response (Succeeded says whether the caller's compares held; Header is the outer txn's).
// Every key in cmps, then and els, nested txns included, must belong to a known instance, and every put and delete must be
// the agent's to write (W1), else ErrNotWriter. Both are checked before any I/O.
func (t *Term) Txn(ctx context.Context, cmps []clientv3.Cmp, then, els []clientv3.Op) (*clientv3.TxnResponse, error) {
	return t.txn(ctx, writeScope{plane: t.plane, inst: t.inst}, cmps, then, els)
}

// txn is Txn with the writable areas given by scope.
func (t *Term) txn(ctx context.Context, scope writeScope, cmps []clientv3.Cmp, then, els []clientv3.Op) (*clientv3.TxnResponse, error) {
	if err := t.Err(); err != nil {
		return nil, err
	}
	if err := checkTxn(t.st.topo, scope, cmps, then, els); err != nil {
		return nil, err
	}
	cli, err := t.st.client(ctx)
	if err != nil {
		return nil, err
	}
	bctx, release := t.bind(ctx)
	defer release()
	writer := WriterKey(t.plane, t.inst)
	resp, err := cli.Txn(bctx).
		If(clientv3.Compare(clientv3.ModRevision(writer), "=", t.writerRev)).
		Then(clientv3.OpTxn(cmps, then, els)).
		Else(clientv3.OpGet(writer)).
		Commit()
	if err != nil {
		return nil, t.cause(fmt.Errorf("state: txn: %w", err))
	}
	if !resp.Succeeded {
		held := "nothing"
		if kvs := resp.Responses[0].GetResponseRange().GetKvs(); len(kvs) > 0 {
			held = fmt.Sprintf("epoch %q at rev %d", kvs[0].Value, kvs[0].ModRevision)
		}
		t.end(fmt.Errorf("%w: the writer key holds %s, this term has epoch %d at rev %d",
			ErrSuperseded, held, t.epoch, t.writerRev))
		return nil, t.Err() // the first cause, if the term had ended meanwhile
	}
	inner := resp.Responses[0].GetResponseTxn()
	if inner == nil {
		return nil, errors.New("state: txn: no inner response")
	}
	inner.Header = resp.Header // etcd leaves the nested header empty
	return (*clientv3.TxnResponse)(inner), nil
}

// buildOp turns clientv3's panics on options a put or delete cannot take into ErrBadOp.
func buildOp(f func() clientv3.Op) (op clientv3.Op, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrBadOp, r)
		}
	}()
	return f(), nil
}

// checkTxn checks that a txn names only keys of known instances, at least one, and that every put and delete lies in
// scope.
func checkTxn(topo Topology, scope scope, cmps []clientv3.Cmp, then, els []clientv3.Op) error {
	c := checker{topo: topo, scope: scope}
	if err := c.txn(cmps, then, els); err != nil {
		return err
	}
	if c.keys == 0 {
		return fmt.Errorf("%w: txn touches no key", ErrBadKey)
	}
	return nil
}

// scope is what a writer may put and delete. del tells a delete from a put: the API may delete keys it may not put
// (E10-D040, E10-D042).
type scope interface {
	check(key, end []byte, del bool) error
}

type checker struct {
	topo  Topology
	scope scope
	keys  int
}

func (c *checker) txn(cmps []clientv3.Cmp, then, els []clientv3.Op) error {
	for _, cmp := range cmps {
		if err := c.key(cmp.KeyBytes(), cmp.GetCompare().GetRangeEnd()); err != nil {
			return err
		}
	}
	for _, ops := range [][]clientv3.Op{then, els} {
		for _, op := range ops {
			if op.IsTxn() {
				if err := c.txn(op.Txn()); err != nil {
					return err
				}
				continue
			}
			if err := c.key(op.KeyBytes(), op.RangeBytes()); err != nil {
				return err
			}
			if op.IsPut() || op.IsDelete() {
				if err := c.scope.check(op.KeyBytes(), op.RangeBytes(), op.IsDelete()); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// key checks one key, or the range [key, end) when end is set. A range must stay inside its instance's subtree: past it
// lie other instances.
func (c *checker) key(key, end []byte) error {
	c.keys++
	k := string(key)
	if inst, ok := RetiredInstance(k); ok {
		// One exact key. It is not a prefix, and a range would walk into the next instance's (E12-D033).
		if len(end) > 0 {
			return fmt.Errorf("%w: %q is one key, not a range", ErrBadKey, k)
		}
		_, err := c.topo.RegionOf(inst)
		return err
	}
	p, inst, err := Owner(k)
	if err != nil {
		return err
	}
	if _, err := c.topo.RegionOf(inst); err != nil {
		return err
	}
	if len(end) > 0 {
		limit := clientv3.GetPrefixRangeEnd(instPrefix(p, inst))
		if string(end) == "\x00" || string(end) > limit {
			return fmt.Errorf("%w: [%q, %q) leaves %s", ErrBadRange, k, end, instPrefix(p, inst))
		}
	}
	return nil
}

// writeScope is what a term of (plane, inst) may put and delete: the rows of PROTOCOL §3.1 whose writer is that
// agent or the controller (W1). The election, epoch and writer keys are not among them; Term writes those itself.
// Two of its keys have a writer of their own: incarnation keys are written only through Incarnations (W6), the
// AgentRecord only through PutRecord, bound to the election session (W7). Each of those writes its kind alone, and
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
func (w writeScope) check(key, end []byte, _ bool) error {
	k := string(key)
	p, inst, err := Owner(k)
	if err != nil {
		return err
	}
	prefixes, exact := w.areas(p, inst)
	if len(end) == 0 && slices.Contains(exact, k) {
		return nil
	}
	for _, pre := range prefixes {
		if !strings.HasPrefix(k, pre) {
			continue
		}
		if len(end) == 0 || (string(end) != "\x00" && string(end) <= clientv3.GetPrefixRangeEnd(pre)) {
			return nil
		}
	}
	via := ""
	switch {
	case w.incarnations:
		via = " through Incarnations"
	case w.record:
		via = " through PutRecord"
	case p == w.plane && inst == w.inst && k == AgentKey(p, inst):
		via = ": the AgentRecord is bound to the election session; PutRecord writes it and Close revokes it"
	}
	if len(end) > 0 {
		return fmt.Errorf("%w: %s/%s may not delete [%q, %q)%s", ErrNotWriter, w.plane, w.inst, k, end, via)
	}
	return fmt.Errorf("%w: %s/%s may not write %q%s", ErrNotWriter, w.plane, w.inst, k, via)
}
