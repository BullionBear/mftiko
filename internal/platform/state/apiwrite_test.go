package state

import (
	"errors"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// The API's scope (W10, E10-D042): specs and accounts to put, statuses only to delete (E10-D040), nothing of an agent's
// or the controller's. Checked before any I/O.
func TestAPIScope(t *testing.T) {
	topo := someInstances()
	spec := SessionSpecKey("sts-tw-1", "a1b2c3")
	status := SessionStatusKey("sts-tw-1", "a1b2c3")
	acct := AccountKey("td-jp-1", 42)
	put := func(k string) kv.Op { return kv.OpPut(k, "v") }
	del := func(k string, opts ...kv.OpOption) kv.Op { return kv.OpDelete(k, opts...) }
	allowed := []struct {
		name string
		op   kv.Op
	}{
		{"put spec", put(spec)},
		{"put account", put(acct)},
		{"delete spec", del(spec)},
		{"delete status", del(status)},
		{"delete account", del(acct)},
		{"delete specs by prefix", del(SessionSpecPrefix("sts-tw-1"), kv.WithPrefix())},
		{"put retirement", put(RetiredKey("sts-tw-1"))},
	}
	for _, c := range allowed {
		if err := checkTxn(topo, apiScope{}, nil, []kv.Op{c.op}, nil); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
	refused := []struct {
		name string
		op   kv.Op
	}{
		{"put status", put(status)},
		{"put session demand", put(SessionDemandKey("sts-tw-1", "a1b2c3"))},
		{"delete session demand", del(SessionDemandKey("sts-tw-1", "a1b2c3"))},
		{"put md demand", put(MDDemandKey("md-tw-1", "a1b2c3", "feed/trade.Binance_Spot_BTCUSDT"))},
		{"put td ack", put(TDAckKey("td-jp-1", "a1b2c3", 42))},
		{"put td pubkey", put(PubkeyKey("td-jp-1"))},
		{"put td scope", put(ScopeKey("td-jp-1", 42, 7))},
		{"put agent record", put(AgentKey(PlaneSTS, "sts-tw-1"))},
		{"put incarnation", put(IncarnationKey(PlaneTD, "td-jp-1", "h"))},
		{"put worker status", put(WorkerStatusKey(PlaneSTS, "sts-tw-1", "h"))},
		{"put controller key", put(AgentKey(PlaneCtl, ControllerInstance))},
		{"delete the whole sts subtree", del(instPrefix(PlaneSTS, "sts-tw-1"), kv.WithPrefix())},
		{"delete retirement", del(RetiredKey("sts-tw-1"))},
	}
	// A range on the retirement key is refused (E12-D033).
	if err := checkTxn(topo, apiScope{}, nil, []kv.Op{del(RetiredKey("sts-tw-1"), kv.WithPrefix())}, nil); !errors.Is(err, ErrBadKey) {
		t.Errorf("delete retirement by prefix: %v, want ErrBadKey", err)
	}
	for _, c := range refused {
		if err := checkTxn(topo, apiScope{}, nil, []kv.Op{c.op}, nil); !errors.Is(err, ErrNotWriter) {
			t.Errorf("%s: %v, want ErrNotWriter", c.name, err)
		}
	}
	// A spec and an account of another region may share a txn: there is one store (E25-D002).
	if err := checkTxn(topo, apiScope{}, nil, []kv.Op{put(spec), put(acct)}, nil); err != nil {
		t.Errorf("two regions: %v", err)
	}
	// Compares may read any key.
	cmp := kv.Compare(kv.ModRevision(status), "=", 3)
	if err := checkTxn(topo, apiScope{}, []kv.Cmp{cmp}, []kv.Op{del(spec), del(status)}, nil); err != nil {
		t.Errorf("delete spec and status on a status compare: %v", err)
	}
}

// Against the store as its owner: a create-only txn creates once and refuses the second, and a status put is refused by
// the scope, which is all that refuses it (E25-D009).
func TestAPIWriterTxn(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "sts-tw-1", "td-tw-1")
	w := newStore(t, s, topo, "").APIWriter()
	key := SessionSpecKey("sts-tw-1", "a1b2c3")
	create := func(val string) (*kv.TxnResponse, error) {
		return w.Txn(ctx, []kv.Cmp{kv.Compare(kv.CreateRevision(key), "=", 0)},
			[]kv.Op{kv.OpPut(key, val)}, []kv.Op{kv.OpGet(key)})
	}
	resp, err := create("first")
	if err != nil || !resp.Succeeded {
		t.Fatalf("first create: %v %+v", err, resp)
	}
	resp, err = create("second")
	if err != nil {
		t.Fatal(err)
	}
	if resp.Succeeded {
		t.Fatal("second create succeeded")
	}
	if kvs := resp.Kvs(0); len(kvs) != 1 || string(kvs[0].Value) != "first" {
		t.Fatalf("value after the refused create: %+v", kvs)
	}
	status := SessionStatusKey("sts-tw-1", "a1b2c3")
	if _, err := w.Txn(ctx, nil, []kv.Op{kv.OpPut(status, "x")}, nil); !errors.Is(err, ErrNotWriter) {
		t.Fatalf("status put: %v", err)
	}
}

func TestAPIRetireTxn(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "sts-tw-1")
	w := newStore(t, s, topo, "").APIWriter()
	agent := AgentKey(PlaneSTS, "sts-tw-1")
	key := RetiredKey("sts-tw-1")
	raw := s.Client(t)
	if _, err := raw.Put(ctx, agent, "rec"); err != nil {
		t.Fatal(err)
	}
	retire := func() (*kv.TxnResponse, error) {
		return w.Txn(ctx,
			[]kv.Cmp{kv.Compare(kv.Version(agent), "=", 0)},
			[]kv.Op{kv.OpPut(key, "sts-tw-1")}, nil)
	}
	resp, err := retire()
	if err != nil {
		t.Fatal(err)
	}
	if resp.Succeeded {
		t.Fatal("agent present, txn succeeded")
	}
	if val, ok := valueOf(t, ctx, raw, key); ok {
		t.Fatalf("marker written %q", val)
	}
	if _, err := raw.Delete(ctx, agent); err != nil {
		t.Fatal(err)
	}
	resp, err = retire()
	if err != nil || !resp.Succeeded {
		t.Fatalf("retire: %v succeeded=%v", err, resp.Succeeded)
	}
	if val, ok := valueOf(t, ctx, raw, key); !ok || val != "sts-tw-1" {
		t.Fatalf("marker %q ok=%v", val, ok)
	}
	if _, err := w.Txn(ctx, nil, []kv.Op{kv.OpDelete(key)}, nil); !errors.Is(err, ErrNotWriter) {
		t.Fatalf("delete: %v", err)
	}
}
