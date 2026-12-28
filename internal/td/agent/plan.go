package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/td/account"
)

// DefaultLinger is how long an account with no owners keeps its worker (E09-D005).
// API td_replica_grace defaults to twice this and must be at least the process's -linger
// (E21-D050). internal/api duplicates the 5s value; planes do not import each other.
const DefaultLinger = 5 * time.Second

// Reasons of a REJECTED ack the plan decides. The worker's own (auth, hedge_mode,
// kind_unsupported) come from its ending; the sealing ones from sealbox.Reason.
const (
	ReasonNoAccount       = "account_not_found"
	ReasonDisabled        = "account_disabled"
	ReasonUnknownKind     = "unknown_kind"
	ReasonKindUnsupported = account.ReasonKindUnsupported
)

// Endpoint is the venue hosts this instance uses for one account kind (E06-D016, as MD's url, E04-D003).
// Empty is the adapter's default.
type Endpoint struct {
	REST      string `json:"rest,omitempty"`
	Stream    string `json:"stream,omitempty"`
	Simulated bool   `json:"simulated,omitempty"`
}

// Spec is one account worker's identity: what Init carries. A change is a new incarnation: a
// resealed credential, another kind, another host. The credentials are in it sealed; Hash has
// their digest only.
type Spec struct {
	APIID               int64
	Kind                string
	Sealed              []byte
	CancelOnDisconnectS uint32
	Endpoint            Endpoint
	Worker              *Worker // the declared implementation (E24-D023); nil is the built-in one

	// held stands for the spec of a worker that an earlier agent started: its hash, and nothing to start it again with.
	held string
}

// Hash is a stable identity of the spec. A declared worker's repository is not in it: the same digest from another
// registry is the same program, and moving it does not restart a trading account.
func (s Spec) Hash() string {
	if s.held != "" {
		return s.held
	}
	sealed := sha256.Sum256(s.Sealed)
	h := sha256.New()
	for _, part := range []string{
		strconv.FormatInt(s.APIID, 10), s.Kind, hex.EncodeToString(sealed[:]),
		strconv.FormatUint(uint64(s.CancelOnDisconnectS), 10),
		s.Endpoint.REST, s.Endpoint.Stream, strconv.FormatBool(s.Endpoint.Simulated),
	} {
		h.Write([]byte(part))
		h.Write([]byte{'\n'})
	}
	if s.Worker != nil { // the built-in worker keeps the hash it had before there were declared ones
		h.Write([]byte("worker\n" + s.Worker.Code + "\n"))
		h.Write(s.Worker.Params)
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// Live is empty: TD has no live config; Init carries everything (E01-D011).
type Live struct{}

// Hash is "" for every Live, which is also what a worker that applied nothing reports: nothing is
// ever pushed.
func (Live) Hash() string { return "" }

// WorkerKey is the account worker of apiID.
func WorkerKey(apiID int64) agent.WorkerKey {
	return agent.WorkerKey("account/" + strconv.FormatInt(apiID, 10))
}

// Kinds are the account kinds the exchange registry declares.
type Kinds interface {
	AccountKind(name string) (exchange.AccountKind, bool)
}

// Opener checks that an account's sealed credentials open with this instance's key and were sealed
// for it (E06-D013). It returns sealbox's error and keeps nothing.
type Opener func(sealed []byte, apiID int64, kind string) error

// outcome is what the plan decided for one demand key: the worker it is served by, or why not.
type outcome struct {
	Session string
	APIID   int64
	Worker  agent.WorkerKey
	Reject  string
	// Wait is why the declared worker cannot start yet (E24-D025). With a Worker, the one before still serves the
	// account. Permanent says that waiting does not help.
	Wait      string
	Permanent bool
	Declared  bool // the account names its own worker, so why the built-in one cannot start says nothing
}

// planIn is what one plan reads. lingering is the previous plan's: when each account lost its last
// owner.
type planIn struct {
	now       time.Time
	linger    time.Duration
	kinds     Kinds
	open      Opener
	endpoints map[string]Endpoint
	demand    agent.Demand[Entry]
	lingering map[int64]time.Time
	prev      map[int64]Spec // the specs the previous plan ran, kept through linger
	workers   Workers        // nil: accounts that declare a worker are rejected (E24-D026)
	pending   func() string  // why a new built-in worker cannot start (E12-D009); nil or "" when it can
	observed  map[agent.WorkerKey]agent.Observed
}

type planOut struct {
	plans     map[agent.WorkerKey]agent.Plan[Spec, Live]
	outcomes  map[string]outcome // by demand key
	lingering map[int64]time.Time
	specs     map[int64]Spec
	wanted    []*Worker // the declared workers to have at hand: those that run, and those to come
	wake      time.Time // when the next lingering account is due to stop; zero if none
}

// plan is the agent's decision, with no I/O: which accounts get a worker, and each demand's verdict.
func plan(in planIn) planOut {
	out := planOut{
		plans: map[agent.WorkerKey]agent.Plan[Spec, Live]{}, outcomes: map[string]outcome{},
		lingering: map[int64]time.Time{}, specs: map[int64]Spec{},
	}
	accounts := map[int64]*Account{}
	owners := map[int64][]string{}
	for key, e := range in.demand.Items {
		switch {
		case e.Account != nil:
			accounts[e.Account.APIID] = e.Account
		case e.Demand != nil:
			owners[e.Demand.APIID] = append(owners[e.Demand.APIID], key)
		}
	}
	// A demand key Decode refused is REJECTED with Decode's reason. An account key it refused
	// leaves that account missing, which its demands report.
	for key, err := range in.demand.Rejected {
		if session, id, ok := demandParts(key); ok {
			out.outcomes[key] = outcome{Session: session, APIID: id, Reject: err.Error()}
		}
	}

	for id, keys := range owners {
		spec, reject := in.specOf(id, accounts[id])
		var c choice
		if reject == "" {
			c = in.choose(id, spec)
			out.want(spec.Worker)
		}
		if c.run {
			out.specs[id] = c.spec
			out.plans[WorkerKey(id)] = agent.Plan[Spec, Live]{Spawn: c.spec, Start: true}
			out.want(c.spec.Worker)
		}
		for _, key := range keys {
			session, _, _ := demandParts(key)
			o := outcome{Session: session, APIID: id, Reject: reject, Wait: c.wait, Permanent: c.permanent, Declared: spec.Worker != nil}
			if c.run {
				o.Worker = WorkerKey(id)
			}
			out.outcomes[key] = o
		}
	}

	// An account whose last owner left keeps its worker for linger (E09-D005), with the spec it ran,
	// unless its declaration now rejects it: that stops at once.
	for _, id := range slices.Sorted(maps.Keys(in.prev)) {
		if _, owned := owners[id]; owned {
			continue
		}
		if _, reject := in.specOf(id, accounts[id]); reject != "" {
			continue
		}
		since, ok := in.lingering[id]
		if !ok {
			since = in.now
		}
		due := since.Add(in.linger)
		if !in.now.Before(due) {
			continue
		}
		out.lingering[id] = since
		out.specs[id] = in.prev[id]
		out.want(in.prev[id].Worker)
		out.plans[WorkerKey(id)] = agent.Plan[Spec, Live]{Spawn: in.prev[id], Start: true}
		if out.wake.IsZero() || due.Before(out.wake) {
			out.wake = due
		}
	}
	return out
}

func (out *planOut) want(w *Worker) {
	if w != nil && !slices.ContainsFunc(out.wanted, w.same) {
		out.wanted = append(out.wanted, w)
	}
}

// specOf is the worker an account runs, or why it cannot run. The kind of an account with a declared worker is the
// worker's business: it may be one that nobody here knows (E24-D024).
func (in planIn) specOf(id int64, a *Account) (Spec, string) {
	switch {
	case a == nil:
		return Spec{}, ReasonNoAccount
	case !a.Enabled:
		return Spec{}, ReasonDisabled
	}
	if a.Worker != nil {
		switch {
		case in.workers == nil:
			return Spec{}, ReasonWorkersOff
		case !a.Worker.valid():
			return Spec{}, reasonBadWorker
		}
	} else {
		kind, ok := in.kinds.AccountKind(a.Kind)
		if !ok || kind.Account == nil {
			return Spec{}, ReasonUnknownKind
		}
		// One trade connection per api_id: the built-in worker does not run a kind that trades several venues
		// (BinancePM) in phase 1 (E06-D014).
		if len(kind.Trades) != 1 {
			return Spec{}, ReasonKindUnsupported
		}
	}
	if err := in.open(a.Sealed, id, a.Kind); err != nil {
		return Spec{}, sealbox.Reason(err)
	}
	return Spec{
		APIID: id, Kind: a.Kind, Sealed: a.Sealed, CancelOnDisconnectS: a.CancelOnDisconnectS,
		Endpoint: in.endpoints[a.Kind], Worker: a.Worker,
	}, ""
}

// demandParts reads a demand key's session and api_id, whatever the instance.
func demandParts(key string) (session string, apiID int64, ok bool) {
	// .../td/{inst}/demand/{session}/{api_id}
	i := strings.LastIndex(key, "/demand/")
	if i < 0 {
		return "", 0, false
	}
	return splitDemand(key[i+len("/demand/"):])
}
