package state

import (
	"context"
	"fmt"
	"slices"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// APIWriter is the API server's write path (PROTOCOL §3.2 W10, DECISIONS E10-D006, E10-D042). The API does not campaign:
// several replicas write at once, so there is no lease and no fence. What keeps two replicas from overwriting each
// other is the caller's own compares in the same txn: create revision 0 to create, the mod revision it read to update
// or delete.
//
// W1 holds by scope, checked before any I/O as Term checks its own:
//   - put: the session specs of STS instances, the accounts of TD instances (the API rows of §3.1), and the
//     exact retirement key of an instance (E12-D033);
//   - delete: specs, accounts, and the session statuses of STS instances (W5). The retirement key is not deleted.
//
// The scope is all that does: the API server connects as the store's owner, whom the store does not check (E25-D009).
type APIWriter struct {
	st *Store
	q  kv.Querier // the caller's transaction, or nil for one of its own
}

// APIWriter is s's write path for the API server.
func (s *Store) APIWriter() *APIWriter { return &APIWriter{st: s} }

// In is the same write path inside q, a transaction of the caller's: what Txn writes is there when that commits, with the
// caller's own rows (E25-D017). From the first Txn on, every other writer of the store waits for it, so the rows come
// first and the commit right after.
func (w *APIWriter) In(q kv.Querier) *APIWriter { return &APIWriter{st: w.st, q: q} }

// Txn runs If(cmps) Then(then) Else(els): Succeeded says whether cmps held. A key outside the API's scope is
// ErrNotWriter, an unknown instance is ErrUnknownInstance; both before any I/O. Otherwise the error is the store's,
// wrapped.
func (w *APIWriter) Txn(ctx context.Context, cmps []kv.Cmp, then, els []kv.Op) (*kv.TxnResponse, error) {
	if err := checkTxn(w.st.topo, apiScope{}, cmps, then, els); err != nil {
		return nil, err
	}
	t := kv.Txn{If: cmps, Then: then, Else: els}
	var resp *kv.TxnResponse
	var err error
	if w.q != nil {
		resp, err = t.In(ctx, w.q)
	} else {
		resp, err = w.st.c.Txn(ctx, t)
	}
	if err != nil {
		return nil, fmt.Errorf("state: %w", err)
	}
	return resp, nil
}

// apiScope is what the API may put and delete (PROTOCOL §3.1, W10).
type apiScope struct{}

func (apiScope) check(key, end string, del bool) error {
	if _, ok := RetiredInstance(key); ok {
		// Put of the exact key only: checkKey has refused a range. Delete stays refused: the record is permanent.
		if !del {
			return nil
		}
		return fmt.Errorf("%w: api may not delete %q", ErrNotWriter, key)
	}
	p, inst, err := Owner(key)
	if err != nil {
		return err
	}
	var prefixes []string
	switch p {
	case PlaneSTS:
		prefixes = []string{SessionSpecPrefix(inst)}
		if del {
			prefixes = append(prefixes, SessionStatusPrefix(inst))
		}
	case PlaneTD:
		prefixes = []string{AccountPrefix(inst)}
	}
	if slices.ContainsFunc(prefixes, func(pre string) bool { return within(pre, key, end) }) {
		return nil
	}
	verb := "write"
	if del {
		verb = "delete"
	}
	if end != "" {
		return fmt.Errorf("%w: api may not %s [%q, %q)", ErrNotWriter, verb, key, end)
	}
	return fmt.Errorf("%w: api may not %s %q", ErrNotWriter, verb, key)
}
