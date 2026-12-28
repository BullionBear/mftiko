package agent

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	shimv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func testSource(c string) *sessionv1.SourceDecl {
	return &sessionv1.SourceDecl{
		Name: "src-" + c, Id: strings.Repeat(c, 16), Code: "sha256:" + strings.Repeat(c, 64), Repository: "example/" + c,
		Params: []byte(`{"who":"` + c + `"}`),
	}
}

func sourceDemand(t *testing.T, session, feed string, src *sessionv1.SourceDecl) (string, []byte) {
	t.Helper()
	b, err := proto.Marshal(&statev1.DemandEntry{Target: &statev1.DemandEntry_Feed{Feed: feed}, Source: src})
	if err != nil {
		t.Fatal(err)
	}
	return state.MDDemandKey(testInst, session, "feed/"+feed), b
}

// The agent reads a declared source's feed as two tokens: no venue, category or topic is unknown to it (E24-D003).
func TestDecodeSource(t *testing.T) {
	src := testSource("a")
	for feed, want := range map[string]error{
		"trade.IBKR_Equity_AAPL": nil,
		"depth10.whatever":       nil,
		"trade.a.b":              errBadFeed,
		"trade.*":                errBadFeed,
	} {
		key, val := sourceDemand(t, "s1", feed, src)
		e, err := Decode(key, val)
		if err != want {
			t.Errorf("%s: %v, want %v", feed, err, want)
		}
		if want == nil && (e.Source.GetId() != src.Id || e.Feed != feed) {
			t.Errorf("%s: %+v", feed, e)
		}
	}
	for name, edit := range map[string]func(*sessionv1.SourceDecl){
		"id":         func(d *sessionv1.SourceDecl) { d.Id = "../x" },
		"code":       func(d *sessionv1.SourceDecl) { d.Code = "latest" },
		"repository": func(d *sessionv1.SourceDecl) { d.Repository = "" },
	} {
		bad := proto.CloneOf(src)
		edit(bad)
		if _, err := Decode(sourceDemand(t, "s1", "trade.Binance_Spot_BTCUSDT", bad)); err != errBadSource {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func sourceFeed(session, feed string, src *sessionv1.SourceDecl) feedIn {
	return feedIn{Key: state.MDDemandKey(testInst, session, "feed/"+feed), Entry: Entry{Session: session, Feed: feed, Source: src}}
}

func TestSourcesArePlacedByDeclaration(t *testing.T) {
	a, b := testSource("a"), testSource("b")
	const btc, ibkr = "mark_price." + testTicker, "trade.IBKR_Equity_AAPL"
	builtin := feedIn{Key: "s0", Entry: Entry{Session: "s0", Feed: btc, Topic: "mark_price", Ticker: testParse(t, testTicker)}}
	feeds := []feedIn{builtin, sourceFeed("s1", btc, a), sourceFeed("s2", btc, b), sourceFeed("s3", btc, a), sourceFeed("s3", ibkr, a)}
	now := time.Unix(100, 0)
	got := assign(testInst, now, time.Second, testMarkets(1024, 1), nil, feeds, snapshot{})
	if len(got.Plans) != 3 {
		t.Fatalf("plans %v", got.Plans)
	}
	ka, kb := agent.WorkerKey("md/src/"+a.Id), agent.WorkerKey("md/src/"+b.Id)
	if f := got.Plans[ka].Live.Feeds; len(f) != 2 || f[0] != btc || f[1] != ibkr {
		t.Fatalf("feeds of a: %v", f)
	}
	if got.Plans[ka].Spawn.Source != a || got.Plans[kb].Spawn.Source != b {
		t.Fatal("a plan lost its declaration")
	}
	for key, want := range map[string]outcome{
		"s0":         {Subject: "md.v1.f." + testInst + "." + btc, Worker: "md/Binance/public/0"},
		feeds[1].Key: {Subject: "md.v1.f." + testInst + "." + a.Id + "." + btc, Worker: ka},
		feeds[2].Key: {Subject: "md.v1.f." + testInst + "." + b.Id + "." + btc, Worker: kb},
		feeds[3].Key: {Subject: "md.v1.f." + testInst + "." + a.Id + "." + btc, Worker: ka},
		feeds[4].Key: {Subject: "md.v1.f." + testInst + "." + a.Id + "." + ibkr, Worker: ka},
	} {
		if o := got.Outcomes[key]; o.Reject != "" || o.Subject != want.Subject || o.Worker != want.Worker {
			t.Errorf("%s: %+v, want %+v", key, o, want)
		}
	}

	// The last owner of a's IBKR feed leaves: it lingers, and is dropped after that. b goes the same way.
	prev := snapshot{Atoms: got.Atoms, Linger: got.Linger}
	next := assign(testInst, now, time.Second, testMarkets(1024, 1), nil, feeds[:2], prev)
	if len(next.Plans) != 3 || len(next.Plans[ka].Live.Feeds) != 2 {
		t.Fatalf("no linger: %v", next.Plans)
	}
	prev = snapshot{Atoms: next.Atoms, Linger: next.Linger}
	next = assign(testInst, now.Add(time.Second), time.Second, testMarkets(1024, 1), nil, feeds[:2], prev)
	if len(next.Plans) != 2 || len(next.Plans[ka].Live.Feeds) != 1 {
		t.Fatalf("after linger: %v", next.Plans)
	}
}

// A built-in worker's spawn hash is what it was before sources: an upgraded agent adopts it (P9).
func TestSpecHashOfBuiltInIsUnchanged(t *testing.T) {
	s := Spec{Venue: "Binance", Route: "public", N: 0, URL: "wss://stream.binance.com:9443/stream"}
	if got := s.Hash(); got != "154dd0252526fbe1" {
		t.Fatalf("hash %s", got)
	}
	a := Spec{Source: testSource("a")}
	if a.Hash() == s.Hash() || a.Hash() == (Spec{Source: testSource("b")}).Hash() {
		t.Fatal("declared sources share a hash")
	}
}

type fakeSources struct {
	ok        bool
	why       string
	permanent bool
	wanted    []string
	path      string
	env       map[string][]string
}

func (f *fakeSources) Want(decls []*sessionv1.SourceDecl) {
	f.wanted = nil
	for _, d := range decls {
		f.wanted = append(f.wanted, d.GetId())
	}
}

func (f *fakeSources) Ready(*sessionv1.SourceDecl) (bool, string, bool) {
	return f.ok, f.why, f.permanent
}

func (f *fakeSources) Launch(d *sessionv1.SourceDecl, env []string) (*shimv1.Launch, error) {
	return &shimv1.Launch{Path: f.path, Dir: "/", Env: append(env, f.env[d.GetId()]...)}, nil
}

// A source that cannot start is not planned, and its ack says why; one that runs stays, whatever its artifact is.
func TestSourceWaits(t *testing.T) {
	a := testSource("a")
	key := agent.WorkerKey("md/src/" + a.Id)
	plans := func() map[agent.WorkerKey]agent.Plan[Spec, Live] {
		return map[agent.WorkerKey]agent.Plan[Spec, Live]{key: {Spawn: Spec{Source: a}}, "md/Binance/public/0": {}}
	}
	running := map[agent.WorkerKey]agent.Observed{key: {State: agent.StateRunning}}
	o := outcome{Worker: key, Feed: "trade.x", Source: a}
	pending, rejected := statev1.EntryState_ENTRY_STATE_PENDING, statev1.EntryState_ENTRY_STATE_REJECTED
	for name, tc := range map[string]struct {
		src     Sources
		planned bool
		state   statev1.EntryState
		reason  string
	}{
		"off":       {nil, false, rejected, ReasonSourcesOff},
		"pulling":   {&fakeSources{why: "artifact_pulling"}, false, pending, "artifact_pulling"},
		"bad kind":  {&fakeSources{why: "artifact_wrong_kind", permanent: true}, false, rejected, "artifact_wrong_kind"},
		"available": {&fakeSources{ok: true}, true, pending, "starting"},
	} {
		p := &plane{sources: tc.src}
		got := plans()
		p.holdSources(got, nil)
		if _, ok := got[key]; ok != tc.planned || len(got) != map[bool]int{true: 2, false: 1}[tc.planned] {
			t.Errorf("%s: plans %v", name, got)
		}
		if st, why := p.waiting(o, pending, "starting", nil); st != tc.state || why != tc.reason {
			t.Errorf("%s: %v %q", name, st, why)
		}
		got = plans()
		p.holdSources(got, running)
		if len(got) != 2 {
			t.Errorf("%s: a running source was dropped: %v", name, got)
		}
	}
}

func TestSilentPolicy(t *testing.T) {
	p := policy{agent.Always{Beat: 30 * time.Second}}
	if p.Silent("md/Binance/public/0", time.Minute) {
		t.Error("a silent built-in worker is only reported")
	}
	if !p.Silent(agent.WorkerKey("md/src/"+testSource("a").Id), time.Minute) {
		t.Error("a silent declared worker is stopped")
	}
}

func testParse(t *testing.T, s string) symbol.UniversalTicker {
	t.Helper()
	u, err := symbol.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}
