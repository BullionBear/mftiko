package agent

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	shimv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/shim/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
	"github.com/BullionBear/mftiko/internal/td/account"
)

const (
	codeA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	codeB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	// what the spec of TestSpecHashWorker hashed to before accounts could declare a worker
	builtInHash = "c0c5eb63be33750d"
)

// fakeWorkers has the digests of ready, and the reasons of the others: "!" in front is a permanent one.
type fakeWorkers map[string]string

func (f fakeWorkers) Want([]*Worker) {}
func (f fakeWorkers) Ready(w *Worker) (bool, string, bool) {
	why := f[w.Code]
	if why != "" && why[0] == '!' {
		return false, why[1:], true
	}
	return why == "", why, false
}
func (f fakeWorkers) Launch(w *Worker, env []string) (*shimv1.Launch, error) {
	return &shimv1.Launch{Path: w.Code, Env: env}, nil
}

func declares(kind, code, params string) map[string]Entry {
	e := acct(42, kind, true, "s")
	if code != "" {
		e.Account.Worker = &Worker{Repository: "reg.example/td", Code: code, Params: []byte(params)}
	}
	return map[string]Entry{"/mftiko/v1/td/td-1/account/42": e, dkey + "s1/42": dem("s1", 42)}
}

// The hashes of accounts that declare nothing must not move: a new agent would restart every one of them.
func TestSpecHashWorker(t *testing.T) {
	s := Spec{APIID: 42, Kind: "Fake", Sealed: []byte("s"), CancelOnDisconnectS: 5, Endpoint: Endpoint{REST: "r", Stream: "w", Simulated: true}}
	if got := s.Hash(); got != builtInHash {
		t.Fatalf("a built-in spec's hash is %s, was %s", got, builtInHash)
	}
	seen := map[string]string{s.Hash(): "built-in"}
	for name, w := range map[string]*Worker{
		"a": {Repository: "r", Code: codeA}, "b": {Repository: "r", Code: codeB}, "a with params": {Repository: "r", Code: codeA, Params: []byte("{}")},
	} {
		s.Worker = w
		if was, dup := seen[s.Hash()]; dup {
			t.Errorf("%s has the hash of %s", name, was)
		}
		seen[s.Hash()] = name
	}
	moved := s
	moved.Worker = &Worker{Repository: "elsewhere", Code: s.Worker.Code, Params: s.Worker.Params}
	if moved.Hash() != s.Hash() {
		t.Error("another repository is another worker")
	}
}

func running(hash string, st agent.State) map[agent.WorkerKey]agent.Observed {
	rep, _ := proto.Marshal(&tdctlv1.Report{State: tdv1.AccountState_ACCOUNT_STATE_READY})
	return map[agent.WorkerKey]agent.Observed{WorkerKey(42): {
		Key: WorkerKey(42), SpecHash: hash, State: st, Report: &workerv1.Report{Contract: account.Contract, Payload: rep},
	}}
}

func TestDeclaredWorker(t *testing.T) {
	const (
		ready    = statev1.EntryState_ENTRY_STATE_READY
		pending  = statev1.EntryState_ENTRY_STATE_PENDING
		rejected = statev1.EntryState_ENTRY_STATE_REJECTED
	)
	specOf := func(code, params string) Spec {
		s := Spec{APIID: 42, Kind: "Fake", Sealed: []byte("s")}
		if code != "" {
			s.Worker = &Worker{Repository: "reg.example/td", Code: code, Params: []byte(params)}
		}
		return s
	}
	a, b, builtIn := specOf(codeA, "{}"), specOf(codeB, "{}"), specOf("", "")
	for _, c := range []struct {
		name     string
		kind     string
		code     string
		workers  Workers
		pending  string // of the built-in worker
		prev     *Spec
		observed map[agent.WorkerKey]agent.Observed
		runs     string // the hash of what is planned; "" is nothing
		state    statev1.EntryState
		reason   string
	}{
		{name: "not enabled", code: codeA, state: rejected, reason: ReasonWorkersOff},
		{name: "not a digest", code: "v1", workers: fakeWorkers{}, state: rejected, reason: reasonBadWorker},
		{name: "a kind nobody knows", kind: "IBKR", code: codeA, workers: fakeWorkers{}, runs: "own", state: pending, reason: "starting"},
		{name: "a kind the built-in does not run", kind: "Multi", code: codeA, workers: fakeWorkers{}, runs: "own", state: pending, reason: "starting"},
		{name: "ready, and the built-in is not", code: codeA, workers: fakeWorkers{}, pending: "artifact_pulling", runs: a.Hash(), state: pending, reason: "starting"},
		{name: "running", code: codeA, workers: fakeWorkers{}, prev: &a, observed: running(a.Hash(), agent.StateRunning), runs: a.Hash(), state: ready},
		{name: "being pulled", code: codeA, workers: fakeWorkers{codeA: "artifact_pulling"}, state: pending, reason: "artifact_pulling"},
		{name: "of the wrong kind", code: codeA, workers: fakeWorkers{codeA: "!artifact_wrong_kind"}, state: rejected, reason: "artifact_wrong_kind"},

		{name: "update being pulled", code: codeB, workers: fakeWorkers{codeB: "artifact_pulling"}, prev: &a, observed: running(a.Hash(), agent.StateRunning),
			runs: a.Hash(), state: ready, reason: "worker_update: artifact_pulling"},
		{name: "update that can never run", code: codeB, workers: fakeWorkers{codeB: "!artifact_wrong_kind"}, prev: &a, observed: running(a.Hash(), agent.StateRunning),
			runs: a.Hash(), state: ready, reason: "worker_update: artifact_wrong_kind"},
		{name: "update, and the old one crashed", code: codeB, workers: fakeWorkers{codeB: "artifact_pulling"}, prev: &a, observed: running(a.Hash(), agent.StateExited),
			runs: a.Hash(), state: pending, reason: "restarting"},
		{name: "update ready", code: codeB, workers: fakeWorkers{}, prev: &a, observed: running(a.Hash(), agent.StateRunning), runs: b.Hash(), state: ready},
		{name: "update from the built-in", code: codeB, workers: fakeWorkers{codeB: "artifact_pulling"}, prev: &builtIn, observed: running(builtIn.Hash(), agent.StateRunning),
			runs: builtIn.Hash(), state: ready, reason: "worker_update: artifact_pulling"},

		// A new agent knows the running worker by its hash only.
		{name: "adopted, artifact not checked yet", code: codeA, workers: fakeWorkers{codeA: "artifact_pulling"}, observed: running(a.Hash(), agent.StateRunning), runs: a.Hash(), state: ready},
		{name: "adopted during an update", code: codeB, workers: fakeWorkers{codeB: "artifact_pulling"}, observed: running(a.Hash(), agent.StateRunning),
			runs: a.Hash(), state: ready, reason: "worker_update: artifact_pulling"},
		{name: "adopted during an update, then crashed", code: codeB, workers: fakeWorkers{codeB: "artifact_pulling"}, prev: &Spec{APIID: 42, held: a.Hash()},
			observed: running(a.Hash(), agent.StateExited), state: pending, reason: "artifact_pulling"},

		{name: "back to a built-in that is not there", workers: fakeWorkers{}, pending: "artifact_pulling", prev: &a, observed: running(a.Hash(), agent.StateRunning),
			runs: a.Hash(), state: ready, reason: "worker_update: artifact_pulling"},
		{name: "back to the built-in", workers: fakeWorkers{}, prev: &a, observed: running(a.Hash(), agent.StateRunning), runs: builtIn.Hash(), state: ready},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.kind == "" {
				c.kind = "Fake"
			}
			in := planIn{
				now: time.Unix(100, 0), linger: time.Second, kinds: kinds, open: opener, demand: demandIn(declares(c.kind, c.code, "{}")),
				workers: c.workers, observed: c.observed, pending: func() string { return c.pending },
			}
			if c.prev != nil {
				in.prev = map[int64]Spec{42: *c.prev}
			}
			out := plan(in)
			got := ""
			if p, ok := out.plans[WorkerKey(42)]; ok {
				got = p.Spawn.Hash()
			}
			if c.runs == "own" {
				own := specOf(c.code, "{}")
				own.Kind = c.kind
				c.runs = own.Hash()
			}
			if got != c.runs {
				t.Errorf("planned %q, want %q", got, c.runs)
			}
			o := out.outcomes[dkey+"s1/42"]
			st, reason, write := decide(o, c.observed, nil)
			reason = (&plane{pending: in.pending}).waiting(o, st, reason, c.observed)
			if st != c.state || reason != c.reason || !write {
				t.Errorf("ack %v %q, want %v %q", st, reason, c.state, c.reason)
			}
		})
	}
}

// Both the worker that runs and the one to come stay on disk.
func TestDeclaredWanted(t *testing.T) {
	old := Spec{APIID: 42, Kind: "Fake", Sealed: []byte("s"), Worker: &Worker{Repository: "r", Code: codeA}}
	out := plan(planIn{now: time.Unix(100, 0), linger: time.Second, kinds: kinds, open: opener, demand: demandIn(declares("Fake", codeB, "")),
		workers: fakeWorkers{codeB: "artifact_pulling"}, prev: map[int64]Spec{42: old}, observed: running(old.Hash(), agent.StateRunning)})
	if len(out.wanted) != 2 || out.wanted[0].Code != codeB || out.wanted[1].Code != codeA {
		t.Fatalf("wanted %+v", out.wanted)
	}
}

func TestDeclaredProgram(t *testing.T) {
	p := &Program{
		Instance: "td-1", Env: []string{"MFTIKO_NATS_URL=u"}, Workers: fakeWorkers{},
		Unseal: func([]byte, int64, string) (sealbox.Credentials, error) { return sealbox.Credentials{Key: "k"}, nil },
		User:   func(string, int64) (string, string, string, error) { return "j", "s", "i", nil },
	}
	spec := Spec{APIID: 42, Kind: "IBKR", Worker: &Worker{Repository: "r", Code: codeA, Params: []byte(`{"port":1}`)}}
	l, err := p.Launch(WorkerKey(42), spec)
	if err != nil || l.GetPath() != codeA || len(l.GetEnv()) != 1 {
		t.Fatalf("%v %v", l, err)
	}
	init, err := p.Init(WorkerKey(42), spec, Live{})
	if err != nil {
		t.Fatal(err)
	}
	in := &tdctlv1.InitPayload{}
	if err := proto.Unmarshal(init.GetPayload(), in); err != nil || string(in.GetParams()) != `{"port":1}` || in.GetKind() != "IBKR" {
		t.Fatalf("%v %v", in, err)
	}
	if _, err := p.Launch(WorkerKey(42), Spec{APIID: 42, held: "h"}); err == nil {
		t.Fatal("a worker nobody knows the program of was started")
	}
}

func TestDecodeWorker(t *testing.T) {
	b, err := proto.Marshal(&statev1.Account{Kind: "IBKR", Enabled: true, Worker: &statev1.AccountWorker{Repository: "r", Code: codeA, Params: []byte("{}")}})
	if err != nil {
		t.Fatal(err)
	}
	e, err := decoder{inst: "td-1"}.Decode(state.AccountKey(state.PlaneTD, "td-1", 42), b)
	if err != nil || e.Account.Worker == nil || e.Account.Worker.Code != codeA || string(e.Account.Worker.Params) != "{}" {
		t.Fatalf("%+v %v", e.Account, err)
	}
}
