package agent

import (
	"context"
	"encoding/base64"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

func (e *env) putSource(session, feed string, src *sessionv1.SourceDecl) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key, val := sourceDemand(e.t, session, feed, src)
	if _, err := e.root.Put(ctx, key, string(val)); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) ack(session, feed string, st statev1.EntryState) *statev1.EntryStatus {
	e.t.Helper()
	got := &statev1.EntryStatus{}
	e.wait(func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := e.root.Get(ctx, state.MDAckKey(testInst, session, "feed/"+feed))
		if err != nil {
			e.t.Fatal(err)
		}
		if len(resp.Kvs) != 1 {
			return false
		}
		if err := proto.Unmarshal(resp.Kvs[0].Value, got); err != nil {
			e.t.Fatal(err)
		}
		return got.GetState() == st
	})
	return got
}

// sourceEnvs has the fake worker serve feeds and keep one journal per declared source.
func sourceEnvs(e *env, extra map[string][]string, srcs ...*sessionv1.SourceDecl) (*fakeSources, map[string]string) {
	fs, paths := &fakeSources{ok: true, path: e.cfg.Conn, env: map[string][]string{}}, map[string]string{}
	for _, s := range srcs {
		paths[s.Id] = filepath.Join(e.t.TempDir(), "journal")
		fs.env[s.Id] = append([]string{envFake + "=1", envServe + "=1", envJournal + "=" + paths[s.Id]}, extra[s.Id]...)
	}
	return fs, paths
}

// One instance serves the same feed from the built-in worker and two declared sources. Equal declarations share a
// worker, a venue the built-in does not know is READY, and a new agent adopts all of them.
func TestSourcesBesideTheBuiltIn(t *testing.T) {
	e := setup(t)
	a, b := testSource("a"), testSource("b")
	fs, paths := sourceEnvs(e, nil, a, b)
	e.cfg.Sources = fs
	e.cfg.SourceEnv = []string{"MFTIKO_NATS_URL=nats://example"}
	e.cfg.SourceCreds = func(id string) (*mdctlv1.NatsCredentials, error) {
		return &mdctlv1.NatsCredentials{UserJwt: "jwt-" + id, Seed: "seed", InboxPrefix: "_INBOX_md"}, nil
	}
	e.cfg.WorkerEnv = append(e.cfg.WorkerEnv, envServe+"=1")
	stop, done, ret := e.start()
	btc, aapl := feedKey("mark_price"), "trade.IBKR_Equity_AAPL"
	e.put("s0", "mark_price")
	e.putSource("s1", btc, a)
	e.putSource("s2", btc, b)
	e.putSource("s3", btc, a)
	e.putSource("s4", aapl, a)
	e.putSource("s5", "bestquote.IBKR_Equity_AAPL", a)
	ready := statev1.EntryState_ENTRY_STATE_READY
	for _, tc := range []struct{ session, feed, root, worker string }{
		{"s0", btc, testInst, "md/Binance/public/0"},
		{"s1", btc, testInst + "." + a.Id, "md/src/" + a.Id},
		{"s2", btc, testInst + "." + b.Id, "md/src/" + b.Id},
		{"s3", btc, testInst + "." + a.Id, "md/src/" + a.Id},
		{"s4", aapl, testInst + "." + a.Id, "md/src/" + a.Id},
	} {
		got := e.ack(tc.session, tc.feed, ready)
		if got.GetSubject() != "md.v1.f."+tc.root+"."+tc.feed || got.GetWorker().GetKey() != tc.worker {
			t.Errorf("%s %s: %+v", tc.session, tc.feed, got)
		}
	}
	if got := e.ack("s5", "bestquote.IBKR_Equity_AAPL", statev1.EntryState_ENTRY_STATE_REJECTED); got.GetReason() != "unsupported" {
		t.Errorf("the worker's reason: %+v", got)
	}

	raw, err := base64.StdEncoding.DecodeString(func() string {
		for _, l := range readJournal(t, paths[a.Id]) {
			if l.Event == "init" {
				return l.Payload
			}
		}
		return ""
	}())
	if err != nil {
		t.Fatal(err)
	}
	init := &mdctlv1.InitPayload{}
	if err := proto.Unmarshal(raw, init); err != nil {
		t.Fatal(err)
	}
	want := &mdctlv1.InitPayload{
		MdInstance: testInst, Params: a.Params, FeedPrefix: "md.v1.f." + testInst + "." + a.Id,
		ViewPrefix: "md.v1.view." + testInst + "." + a.Id,
		Nats:       &mdctlv1.NatsCredentials{UserJwt: "jwt-" + a.Id, Seed: "seed", InboxPrefix: "_INBOX_md"},
	}
	if !proto.Equal(init, want) {
		t.Errorf("init %v, want %v", init, want)
	}

	stop()
	waitDone(t, done, ret)
	cfg := e.cfg
	cfg.Term.ID = t.Name() + "-next"
	cfg.Sources = &fakeSources{why: "artifact_pulling"} // nothing on disk yet: the workers it adopts still run
	stop, _, _ = e.startWith(cfg)
	defer stop()
	e.wait(func() bool { return e.record().GetEpoch() == 2 })
	time.Sleep(300 * time.Millisecond)
	for _, s := range []*sessionv1.SourceDecl{a, b} {
		if n, stops := countEvent(t, paths[s.Id], "start"), countEvent(t, paths[s.Id], "stop"); n != 1 || stops != 0 {
			t.Errorf("source %s: %d starts, %d stops", s.Name, n, stops)
		}
	}
	e.ack("s1", btc, ready)
}

// A declared worker that sends no Beat is stopped and spawned again; the built-in is left alone (E24-D008).
func TestSilentSourceIsReplaced(t *testing.T) {
	e := setup(t)
	a := testSource("a")
	fs, paths := sourceEnvs(e, map[string][]string{a.Id: {envMute + "=1"}}, a)
	e.cfg.Sources = fs
	e.cfg.WorkerEnv = append(e.cfg.WorkerEnv, envServe+"=1", envMute+"=1")
	e.cfg.Policy = policy{agent.Always{Backoff: agent.Backoff{Min: 50 * time.Millisecond, Max: 200 * time.Millisecond}, Beat: time.Second}}
	stop, _, _ := e.start()
	defer stop()
	e.put("s0", "mark_price")
	e.putSource("s1", feedKey("mark_price"), a)
	e.wait(func() bool {
		m, _ := filepath.Glob(paths[a.Id])
		return len(m) == 1 && countEvent(t, paths[a.Id], "start") >= 2
	})
	if n := countEvent(t, paths[a.Id], "stop"); n == 0 {
		t.Error("the silent worker was not asked to stop")
	}
	builtin := e.waitJournal()
	if strings.Contains(builtin, a.Id) {
		t.Fatalf("journal %s", builtin)
	}
	if n := countEvent(t, builtin, "start"); n != 1 {
		t.Errorf("the built-in worker was started %d times", n)
	}
}

// An instance without sources says so instead of leaving the session waiting.
func TestSourcesOff(t *testing.T) {
	e := setup(t)
	stop, _, _ := e.start()
	defer stop()
	e.putSource("s1", feedKey("mark_price"), testSource("a"))
	if got := e.ack("s1", feedKey("mark_price"), statev1.EntryState_ENTRY_STATE_REJECTED); got.GetReason() != ReasonSourcesOff {
		t.Fatalf("%+v", got)
	}
}
