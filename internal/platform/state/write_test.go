package state

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

func TestCheckTxn(t *testing.T) {
	topo := someInstances()
	ctl := writeScope{plane: PlaneCtl, inst: ControllerInstance}
	const sid, entry = "a1b2c3", "feed/trade.BinanceUM_Perp_BTCUSDT"
	spec := SessionSpecKey("sts-tw-1", sid)
	demand := SessionDemandKey("sts-tw-1", sid)
	jpDemand := MDDemandKey("md-jp-1", sid, entry)
	jpAck := MDAckKey("md-jp-1", sid, entry)
	twAgent := AgentKey(PlaneMD, "md-tw-1") // another instance
	put := func(k string) kv.Op { return kv.OpPut(k, "v") }
	get := func(k string) kv.Op { return kv.OpGet(k) }

	ok := []struct {
		name string
		cmps []kv.Cmp
		then []kv.Op
		els  []kv.Op
	}{
		{"one put", nil, []kv.Op{put(jpDemand)}, nil},
		{"two instances", []kv.Cmp{kv.Compare(kv.Version(spec), ">", 0)},
			[]kv.Op{put(demand)}, []kv.Op{get(twAgent)}},
		{"instances of two regions", nil, []kv.Op{put(demand), put(jpDemand)}, nil},
		{"demand and ack of one provider", []kv.Cmp{kv.Compare(kv.CreateRevision(jpAck), "=", 0)},
			[]kv.Op{put(jpDemand)}, nil},
		{"prefix delete inside the instance", nil,
			[]kv.Op{kv.OpDelete(DemandPrefix(PlaneMD, "md-jp-1")+sid+"/", kv.WithPrefix())}, nil},
		{"whole instance", nil,
			[]kv.Op{kv.OpGet(instPrefix(PlaneMD, "md-jp-1"), kv.WithPrefix())}, nil},
	}
	for _, c := range ok {
		if err := checkTxn(topo, ctl, c.cmps, c.then, c.els); err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}

	bad := []struct {
		name string
		cmps []kv.Cmp
		then []kv.Op
		els  []kv.Op
		want error
	}{
		{"compare of an unknown instance", []kv.Cmp{kv.Compare(kv.Version(AgentKey(PlaneMD, "md-kr-1")), ">", 0)},
			[]kv.Op{put(demand)}, nil, ErrUnknownInstance},
		{"range past the instance", nil,
			[]kv.Op{kv.OpDelete(demand, kv.WithRange(Root+"/sts/sts-tw-2/"))}, nil, ErrBadRange},
		{"no keys", nil, nil, nil, ErrBadKey},
		{"key outside Root", nil, []kv.Op{put("/elsewhere")}, nil, ErrBadKey},
		{"unknown instance", nil, []kv.Op{put(AgentKey(PlaneMD, "md-kr-1"))}, nil, ErrUnknownInstance},
	}
	for _, c := range bad {
		if err := checkTxn(topo, ctl, c.cmps, c.then, c.els); !errors.Is(err, c.want) {
			t.Errorf("%s: %v; want %v", c.name, err, c.want)
		}
	}
}

// W1: each agent, and the controller, writes only the rows of PROTOCOL §3.1 whose writer it is.
func TestWriteScope(t *testing.T) {
	topo := someInstances()
	for _, inst := range []string{"sts-tw-2", "md-tw-2", "td-tw-2", "ctl-tw-2"} {
		topo.Instances[inst] = "tw"
	}
	const sid, entry = "a1b2c3", "feed/trade.BinanceUM_Perp_BTCUSDT"
	h := WorkerHash("w")

	// reserved are the keys no process writes through the write API: incarnations outside Incarnations, and what is no
	// key of PROTOCOL §3.1.
	reserved := func(p Plane, inst string) []string {
		return []string{
			instPrefix(p, inst) + "epoch",
			IncarnationKey(p, inst, h),
			instPrefix(p, inst) + "other",
			AgentKey(p, inst) + "/sub", // an exact key is not a prefix
		}
	}
	cases := []struct {
		scope    writeScope
		writable []string
		denied   []string
	}{
		{
			scope: writeScope{plane: PlaneSTS, inst: "sts-tw-1"},
			writable: []string{
				SessionStatusKey("sts-tw-1", sid),
				WorkerStatusKey(PlaneSTS, "sts-tw-1", h),
			},
			denied: append(reserved(PlaneSTS, "sts-tw-1"),
				AgentKey(PlaneSTS, "sts-tw-1"),    // goes with the lease: PutRecord only (W7)
				SessionSpecKey("sts-tw-1", sid),   // the API server's
				SessionDemandKey("sts-tw-1", sid), // the controller's: STS only reads its assignments
				SessionStatusKey("sts-tw-2", sid),
				AgentKey(PlaneSTS, "sts-tw-2"),
				MDDemandKey("md-jp-1", sid, entry), // no longer the STS agent's to write (E09-D001)
				TDDemandKey("td-tw-1", sid, 42),
				MDAckKey("md-jp-1", sid, entry), // the provider's
				TDAckKey("td-jp-1", sid, 42),
				PubkeyKey("td-tw-1"),
				ScopeKey("td-tw-1", 42, 7),
				AgentKey(PlaneMD, "md-tw-1"),
				AgentKey(PlaneCtl, ControllerInstance),
			),
		},
		{
			scope: writeScope{plane: PlaneMD, inst: "md-tw-1"},
			writable: []string{
				MDAckKey("md-tw-1", sid, entry),
				SelectorKey("md-tw-1", "s1"),
				PlacementKey("md-tw-1", "a1"),
				WorkerStatusKey(PlaneMD, "md-tw-1", h),
			},
			denied: append(reserved(PlaneMD, "md-tw-1"),
				AgentKey(PlaneMD, "md-tw-1"),
				MDDemandKey("md-tw-1", sid, entry), // providers only read demands (PROTOCOL §3.3 N7)
				MDAckKey("md-tw-2", sid, entry),
				SelectorKey("md-tw-2", "s1"),
				AgentKey(PlaneMD, "md-tw-2"),
				AgentKey(PlaneTD, "td-tw-1"),
				PubkeyKey("td-tw-1"),
				ScopeKey("td-tw-1", 42, 7),
				SessionStatusKey("sts-tw-1", sid),
			),
		},
		{
			scope: writeScope{plane: PlaneTD, inst: "td-tw-1"},
			writable: []string{
				TDAckKey("td-tw-1", sid, 42),
				WorkerStatusKey(PlaneTD, "td-tw-1", h),
				PubkeyKey("td-tw-1"),
				ScopeKey("td-tw-1", 42, 7),
			},
			denied: append(reserved(PlaneTD, "td-tw-1"),
				AgentKey(PlaneTD, "td-tw-1"),
				AccountKey("td-tw-1", 42), // the API server's
				TDDemandKey("td-tw-1", sid, 42),
				TDAckKey("td-tw-2", sid, 42),
				PubkeyKey("td-tw-2"),
				ScopeKey("td-tw-2", 42, 7),
				WorkerStatusKey(PlaneTD, "td-tw-2", h),
				MDAckKey("md-tw-1", sid, entry),
			),
		},
		{
			scope: writeScope{plane: PlaneCtl, inst: ControllerInstance},
			writable: []string{
				SessionDemandKey("sts-tw-1", sid),
				SessionDemandKey("sts-tw-2", sid),
				MDDemandKey("md-jp-1", sid, entry), // another region's MD instance
				MDDemandKey("md-tw-1", sid, "select/top10"),
				TDDemandKey("td-jp-1", sid, 42),
			},
			denied: append(reserved(PlaneCtl, ControllerInstance),
				AgentKey(PlaneCtl, ControllerInstance), // PutRecord only
				SessionSpecKey("sts-tw-1", sid),        // the API server's
				AccountKey("td-jp-1", 42),
				SessionStatusKey("sts-tw-1", sid), // the agents' own keys
				MDAckKey("md-jp-1", sid, entry),
				TDAckKey("td-tw-1", sid, 42),
				PubkeyKey("td-tw-1"),
				ScopeKey("td-tw-1", 42, 7),
				AgentKey(PlaneMD, "md-tw-1"),
				WorkerStatusKey(PlaneSTS, "sts-tw-1", h),
				SelectorKey("md-tw-1", "s1"),
				IncarnationKey(PlaneTD, "td-tw-1", h),
				WorkerStatusKey(PlaneCtl, ControllerInstance, h), // the controller has no workers
				DemandPrefix(PlaneCtl, ControllerInstance)+"x",   // nor demands of its own
				AgentKey(PlaneCtl, "ctl-tw-2"),                   // a name that is not the controller's
				DemandPrefix(PlaneCtl, "ctl-tw-2")+"x",
			),
		},
		{
			// A controller scope under any other name writes nothing (Campaign refuses the name in the first place).
			scope: writeScope{plane: PlaneCtl, inst: "ctl-tw-2"},
			denied: []string{
				SessionDemandKey("sts-tw-1", sid),
				MDDemandKey("md-jp-1", sid, entry),
				TDDemandKey("td-tw-1", sid, 42),
				AgentKey(PlaneCtl, "ctl-tw-2"),
				AgentKey(PlaneCtl, ControllerInstance),
			},
		},
		// The AgentRecord, written by PutRecord alone (W7).
		{
			scope:    writeScope{plane: PlaneMD, inst: "md-tw-1", record: true},
			writable: []string{AgentKey(PlaneMD, "md-tw-1")},
			denied: append(reserved(PlaneMD, "md-tw-1"),
				WorkerStatusKey(PlaneMD, "md-tw-1", h),
				MDAckKey("md-tw-1", sid, entry),
				PlacementKey("md-tw-1", "a1"),
				AgentKey(PlaneMD, "md-tw-2"),
				AgentKey(PlaneCtl, ControllerInstance),
			),
		},
		{
			scope:    writeScope{plane: PlaneCtl, inst: ControllerInstance, record: true},
			writable: []string{AgentKey(PlaneCtl, ControllerInstance)},
			denied: append(reserved(PlaneCtl, ControllerInstance),
				SessionDemandKey("sts-tw-1", sid),
				MDDemandKey("md-jp-1", sid, entry),
				AgentKey(PlaneMD, "md-tw-1"),
				AgentKey(PlaneCtl, "ctl-tw-2"),
			),
		},
		{
			scope:  writeScope{plane: PlaneCtl, inst: "ctl-tw-2", record: true},
			denied: []string{AgentKey(PlaneCtl, "ctl-tw-2"), AgentKey(PlaneCtl, ControllerInstance)},
		},
		{
			// The controller has no workers, hence no incarnations (LoadIncarnations refuses it too).
			scope:  writeScope{plane: PlaneCtl, inst: ControllerInstance, incarnations: true},
			denied: []string{IncarnationKey(PlaneCtl, ControllerInstance, h), AgentKey(PlaneCtl, ControllerInstance)},
		},
		{
			scope:    writeScope{plane: PlaneTD, inst: "td-tw-1", incarnations: true},
			writable: []string{IncarnationKey(PlaneTD, "td-tw-1", h)},
			denied: []string{
				AgentKey(PlaneTD, "td-tw-1"),
				IncarnationKey(PlaneTD, "td-tw-2", h),
				PubkeyKey("td-tw-1"),
				ScopeKey("td-tw-1", 42, 7),
			},
		},
	}
	for _, c := range cases {
		name := fmt.Sprintf("%s/%s(incarnations=%v, record=%v)", c.scope.plane, c.scope.inst, c.scope.incarnations, c.scope.record)
		for _, k := range c.writable {
			for _, op := range []kv.Op{kv.OpPut(k, "v"), kv.OpDelete(k)} {
				if err := checkTxn(topo, c.scope, nil, []kv.Op{op}, nil); err != nil {
					t.Errorf("%s: %s refused: %v", name, k, err)
				}
			}
		}
		for _, k := range c.denied {
			ops := map[string]kv.Op{
				"put":    kv.OpPut(k, "v"),
				"delete": kv.OpDelete(k),
			}
			for kind, op := range ops {
				if err := checkTxn(topo, c.scope, nil, []kv.Op{op}, nil); !errors.Is(err, ErrNotWriter) {
					t.Errorf("%s: %s %s: %v, want ErrNotWriter", name, kind, k, err)
				}
			}
			// Reading it is fine.
			if err := checkTxn(topo, c.scope, []kv.Cmp{kv.Compare(kv.Version(k), ">", 0)},
				[]kv.Op{kv.OpGet(k)}, nil); err != nil {
				t.Errorf("%s: reading %s: %v", name, k, err)
			}
		}
	}

	// Ranged deletes: within one writable prefix only; exact keys take no range.
	rangeDel := func(scope writeScope) func(key string, opts ...kv.OpOption) error {
		return func(key string, opts ...kv.OpOption) error {
			err := checkTxn(topo, scope, nil, []kv.Op{kv.OpDelete(key, opts...)}, nil)
			return err
		}
	}
	sts := rangeDel(writeScope{plane: PlaneSTS, inst: "sts-tw-1"})
	ctl := rangeDel(writeScope{plane: PlaneCtl, inst: ControllerInstance})
	for name, err := range map[string]error{
		"STS: all statuses":                    sts(SessionStatusPrefix("sts-tw-1"), kv.WithPrefix()),
		"STS: range up to the prefix's end":    sts(SessionStatusKey("sts-tw-1", "a"), kv.WithRange(kv.PrefixEnd(SessionStatusPrefix("sts-tw-1")))),
		"STS: workers between two hashes":      sts(WorkerStatusKey(PlaneSTS, "sts-tw-1", "0"), kv.WithRange(WorkerStatusKey(PlaneSTS, "sts-tw-1", "8"))),
		"controller: one session's MD demands": ctl(DemandPrefix(PlaneMD, "md-jp-1")+sid+"/", kv.WithPrefix()),
		"controller: every demand of md-jp-1":  ctl(DemandPrefix(PlaneMD, "md-jp-1"), kv.WithPrefix()),
		"controller: one session's TD demands": ctl(DemandPrefix(PlaneTD, "td-jp-1")+sid+"/", kv.WithPrefix()),
	} {
		if err != nil {
			t.Errorf("ranged delete, %s: %v", name, err)
		}
	}
	for name, err := range map[string]error{
		"STS: whole instance":                   sts(instPrefix(PlaneSTS, "sts-tw-1"), kv.WithPrefix()),
		"STS: status into worker":               sts(SessionStatusKey("sts-tw-1", "a"), kv.WithRange(WorkerStatusPrefix(PlaneSTS, "sts-tw-1")+"x")),
		"STS: past the status prefix":           sts(SessionStatusKey("sts-tw-1", "a"), kv.WithRange(instPrefix(PlaneSTS, "sts-tw-1")+"statut")),
		"STS: agent as a prefix":                sts(AgentKey(PlaneSTS, "sts-tw-1"), kv.WithPrefix()),
		"STS: its own demands":                  sts(DemandPrefix(PlaneSTS, "sts-tw-1"), kv.WithPrefix()),
		"controller: whole MD instance":         ctl(instPrefix(PlaneMD, "md-jp-1"), kv.WithPrefix()),
		"controller: demand prefix, no slash":   ctl(instPrefix(PlaneMD, "md-jp-1")+"demand", kv.WithPrefix()), // covers demandX
		"controller: demands into incarnations": ctl(DemandPrefix(PlaneMD, "md-jp-1"), kv.WithRange(PlacementPrefix("md-jp-1"))),
		"controller: its own record as prefix":  ctl(AgentKey(PlaneCtl, ControllerInstance), kv.WithPrefix()),
	} {
		if !errors.Is(err, ErrNotWriter) {
			t.Errorf("ranged delete, %s: %v, want ErrNotWriter", name, err)
		}
	}
}

// Every kind of write from a superseded agent fails, ends the term, and changes nothing; after the first failure
// the rest fail without I/O.
func TestSupersededWritesFail(t *testing.T) {
	writes := []struct {
		name string
		do   func(ctx context.Context, term *Term, key string) error
	}{
		{"put", func(ctx context.Context, term *Term, key string) error { return term.Put(ctx, key, "new") }},
		{"delete", func(ctx context.Context, term *Term, key string) error { return term.Delete(ctx, key) }},
		{"record", func(ctx context.Context, term *Term, _ string) error { return term.PutRecord(ctx, "new") }},
		{"txn", func(ctx context.Context, term *Term, key string) error {
			_, err := term.Txn(ctx, []kv.Cmp{kv.Compare(kv.Version(key), ">", 0)},
				[]kv.Op{kv.OpPut(key, "new")}, []kv.Op{kv.OpPut(key, "else")})
			return err
		}},
		{"read", func(ctx context.Context, term *Term, key string) error {
			_, err := term.Txn(ctx, nil, []kv.Op{kv.OpGet(key)}, nil)
			return err
		}},
	}
	insts := []string{"md-tw-1", "md-tw-2", "md-tw-3", "md-tw-4", "md-tw-5"}
	s, topo := onShared(t, insts...)
	raw := s.Client(t)
	for i, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			ctx := testCtx(t)
			inst := insts[i] // a fresh instance per case: its epoch is bumped for good
			cl := newStore(t, s, topo, inst)
			term := campaign(t, ctx, cl, PlaneMD, inst, TermOptions{})
			key := WorkerStatusKey(PlaneMD, inst, WorkerHash("md/BinanceUM/default/1"))
			if _, err := raw.Put(ctx, key, "orig"); err != nil {
				t.Fatal(err)
			}
			before := mustGet(t, ctx, raw, key).Kvs[0]

			s.TakeOver(t, inst)
			if err := w.do(ctx, term, key); !errors.Is(err, ErrSuperseded) {
				t.Fatalf("write after being superseded: %v", err)
			}
			waitDone(t, term, time.Second)
			if !errors.Is(term.Err(), ErrSuperseded) {
				t.Fatalf("Err = %v", term.Err())
			}
			after := mustGet(t, ctx, raw, key).Kvs
			if len(after) != 1 || string(after[0].Value) != "orig" || after[0].ModRevision != before.ModRevision {
				t.Fatalf("key changed: %v", after)
			}

			// No more I/O: with the store closed, any call would fail with something else.
			cl.Close()
			for _, again := range writes {
				if err := again.do(ctx, term, key); !errors.Is(err, ErrSuperseded) {
					t.Fatalf("%s after the term ended: %v", again.name, err)
				}
			}
		})
	}
}

func TestWrites(t *testing.T) {
	ctx := testCtx(t)
	s, topo := onShared(t, "sts-tw-1")
	raw := s.Client(t)
	term := campaign(t, ctx, newStore(t, s, topo, "sts-tw-1"), PlaneSTS, "sts-tw-1", TermOptions{})
	status := SessionStatusKey("sts-tw-1", "a1b2c3")
	other := WorkerStatusKey(PlaneSTS, "sts-tw-1", WorkerHash("a1b2c3"))

	if err := term.Put(ctx, other, "record"); err != nil {
		t.Fatal(err)
	}
	if v, ok := valueOf(t, ctx, raw, other); !ok || v != "record" {
		t.Fatalf("after Put: %q, %v", v, ok)
	}
	if err := term.Delete(ctx, other); err != nil {
		t.Fatal(err)
	}
	if v, ok := valueOf(t, ctx, raw, other); ok {
		t.Fatalf("after Delete: %q", v)
	}

	// Caller's compare false: Else runs, the term goes on.
	resp, err := term.Txn(ctx,
		[]kv.Cmp{kv.Compare(kv.Value(status), "=", "nope")},
		[]kv.Op{kv.OpPut(status, "then")},
		[]kv.Op{kv.OpPut(other, "else")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Succeeded || resp.Revision == 0 {
		t.Fatalf("false compare: %+v", resp)
	}
	if !running(term) {
		t.Fatalf("a false caller compare ended the term: %v", term.Err())
	}
	if _, ok := valueOf(t, ctx, raw, status); ok {
		t.Fatal("Then ran on a false compare")
	}
	if v, _ := valueOf(t, ctx, raw, other); v != "else" {
		t.Fatalf("Else did not run: %q", v)
	}

	// Caller's compare true: Then runs, its responses come back.
	resp, err = term.Txn(ctx,
		[]kv.Cmp{kv.Compare(kv.CreateRevision(status), "=", 0)},
		[]kv.Op{kv.OpPut(status, "then"), kv.OpGet(other)},
		nil)
	if err != nil {
		t.Fatal(err)
	}
	if kvs := resp.Kvs(1); !resp.Succeeded || len(kvs) != 1 || string(kvs[0].Value) != "else" {
		t.Fatalf("true compare: %+v %v", resp, kvs)
	}
	if kvs := mustGet(t, ctx, raw, status).Kvs; len(kvs) != 1 || string(kvs[0].Value) != "then" || kvs[0].ModRevision != resp.Revision {
		t.Fatalf("Then: %v at rev %d", kvs, resp.Revision)
	}

	// Prefix delete inside the instance.
	if err := term.Delete(ctx, SessionStatusPrefix("sts-tw-1"), kv.WithPrefix()); err != nil {
		t.Fatal(err)
	}
	if _, ok := valueOf(t, ctx, raw, status); ok {
		t.Fatal("prefix delete left the key")
	}

	// The AgentRecord goes with the lease: PutRecord writes it, not Put (W7).
	err = term.Put(ctx, AgentKey(PlaneSTS, "sts-tw-1"), "record")
	if !errors.Is(err, ErrNotWriter) || !strings.Contains(err.Error(), "PutRecord") {
		t.Fatalf("Put of the AgentRecord: %v", err)
	}

	// Refused before any I/O, and the term goes on.
	for name, err := range map[string]error{
		"put outside Root":      term.Put(ctx, "/elsewhere", "v"),
		"put, unknown instance": term.Put(ctx, AgentKey(PlaneSTS, "sts-kr-1"), "v"),
		"delete its instance":   term.Delete(ctx, instPrefix(PlaneSTS, "sts-tw-1"), kv.WithPrefix()),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if !running(term) {
		t.Fatalf("a refused write ended the term: %v", term.Err())
	}
}

// The store refuses by role what the write scope refuses by itself (W1, E25-D009): a program that got past the scope
// gets no further. The API server is the exception, whom only its scope holds.
func TestStoreRefusesWhatTheScopeDoes(t *testing.T) {
	ctx := testCtx(t)
	insts := []string{"sts-tw-1", "md-tw-1", "md-tw-2", "td-tw-1", ControllerInstance}
	s, topo := onShared(t, insts...)
	keys := []string{RetiredKey("md-tw-1"), SessionSpecKey("sts-tw-1", "a"), SessionStatusKey("sts-tw-1", "a"), AccountKey("td-tw-1", 1), PubkeyKey("td-tw-1"),
		ScopeKey("td-tw-1", 1, 1), TDAckKey("td-tw-1", "a", 1), MDAckKey("md-tw-1", "a", "feed/x"), SelectorKey("md-tw-1", "h"), PlacementKey("md-tw-1", "h")}
	for _, inst := range insts {
		p := planeOf(inst)
		keys = append(keys, AgentKey(p, inst), IncarnationKey(p, inst, "h"), WorkerStatusKey(p, inst, "h"), DemandPrefix(p, inst)+"a/b")
	}
	for _, inst := range insts {
		p := planeOf(inst)
		st := newStore(t, s, topo, inst)
		term := campaign(t, ctx, st, p, inst, TermOptions{})
		for _, key := range keys {
			scoped := false
			for _, scope := range []writeScope{{plane: p, inst: inst}, {plane: p, inst: inst, record: true}, {plane: p, inst: inst, incarnations: true}} {
				scoped = scoped || checkTxn(topo, scope, nil, []kv.Op{kv.OpPut(key, "v")}, nil) == nil
			}
			_, err := st.c.Txn(ctx, kv.Txn{Fence: &kv.Fence{Inst: inst, Epoch: term.Epoch()}, Then: []kv.Op{kv.OpPut(key, "v")}})
			if scoped != (err == nil) || (err != nil && !errors.Is(err, kv.ErrDenied)) {
				t.Errorf("%s puts %s: the scope says %v, the store %v", inst, key, scoped, err)
			}
		}
	}
}
