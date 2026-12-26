package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/BullionBear/mftiko/internal/platform/agent"
	"github.com/BullionBear/mftiko/internal/platform/agent/fleet"
	"github.com/BullionBear/mftiko/internal/platform/agent/latest"
	"github.com/BullionBear/mftiko/internal/platform/agent/runner"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// writeTimeout bounds one etcd read or write of the acks.
const writeTimeout = 5 * time.Second

// Config is one TD agent.
type Config struct {
	Topology state.Topology
	Instance string
	Dial     state.DialFunc
	Term     state.TermOptions

	WorkDir string
	Shim    string // mftiko-shim
	Account string // mftiko-td-account on the host, for development and tests; ignored when Worker is set
	// Worker is where every new spawn gets the account worker (P9): a *latest.Source in production (E12-D010).
	// Run starts its goroutine. Nil runs Account.
	Worker    latest.Launcher
	ShimEnv   []string
	WorkerEnv []string // MFTIKO_NATS_URL: the worker's NATS credentials come in Init (E06-D011)
	// ExtraEnv is appended to one worker's environment at launch. Tests use it.
	ExtraEnv func(agent.WorkerKey) []string

	Kinds     Kinds
	Endpoints map[string]Endpoint // by account kind (E06-D016)
	Open      Opener              // checks sealed credentials, at plan time
	Unseal    Unsealer            // opens them, at spawn
	// Pubkey is this instance's public key, from -seal-key.
	// Publish writes it to /td/{inst}/pubkey after the election when the stored value parses
	// to a different key (E21-D004, E21-D035). A zero key is a real curve point, so Publish
	// is the signal. Tests leave it false. The agent writes etcd only; it does not touch Postgres.
	Pubkey  sealbox.PublicKey
	Publish bool
	User    NATSUser // signs the worker's NATS user, at spawn
	// Workers runs the implementations accounts declare (E24-D023). Nil, the default, rejects those accounts with
	// ReasonWorkersOff: such a program can read what this agent's user can, which is every key of this instance
	// (E24-D026). A Run method, when it has one, is started like the Worker's.
	Workers Workers

	Policy     agent.Policy // DefaultPolicy if nil
	Linger     time.Duration
	Resync     time.Duration
	StaleAfter time.Duration
	Mirror     state.MirrorOptions
	Release    string
	Started    func(pid int)
	// LogRetain is how long logs of a worker key that no longer appears are kept (E12-D041).
	// Zero selects runner.DefaultLogRetain. The command passes -log-retain-days.
	LogRetain time.Duration
	Log       zerolog.Logger
	Now       func() time.Time
}

func (cfg Config) validate() error {
	switch {
	case cfg.Instance == "" || cfg.WorkDir == "" || cfg.Shim == "" || (cfg.Account == "" && cfg.Worker == nil):
		return errors.New("td: agent config incomplete")
	case cfg.Kinds == nil || cfg.Open == nil || cfg.Unseal == nil || cfg.User == nil:
		return errors.New("td: agent config incomplete")
	}
	return nil
}

// Run is the agent's main: connect, win the term, mirror demand and accounts, and reconcile until
// the term ends or ctx is done. Account workers outlive the process (E01-D002).
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if cfg.Linger <= 0 {
		cfg.Linger = DefaultLinger
	}
	cl, term, err := runner.Connect(ctx, cfg.Topology, state.PlaneTD, cfg.Instance, cfg.Dial, cfg.Term)
	if err != nil {
		return err
	}
	defer cl.Close()
	defer func() {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		term.Close(cctx) //nolint:errcheck // the record goes with the session either way
		cancel()
	}()
	home, err := runner.Home(cl, cfg.Instance)
	if err != nil {
		return err
	}
	reader, err := cl.Reader(home)
	if err != nil {
		return err
	}
	if cfg.Publish {
		pctx, cancel := context.WithTimeout(ctx, writeTimeout)
		err := runner.PublishPubkey(pctx, reader, term, state.PlaneTD, cfg.Instance, cfg.Pubkey)
		cancel()
		if err != nil {
			return err
		}
	}
	mopt := cfg.Mirror
	if mopt.Log == nil {
		mopt.Log = &cfg.Log
	}
	demand, err := state.NewMirror(reader, state.DemandPrefix(state.PlaneTD, cfg.Instance), mopt)
	if err != nil {
		return err
	}
	accounts, err := state.NewMirror(reader, state.AccountPrefix(state.PlaneTD, cfg.Instance), mopt)
	if err != nil {
		return err
	}
	mctx, stop := context.WithCancel(ctx)
	defer stop()
	go demand.Run(mctx)   //nolint:errcheck // ends with mctx
	go accounts.Run(mctx) //nolint:errcheck // ends with mctx
	src := runner.Join(demand, accounts)
	go src.Run(mctx.Done())

	numbers, err := state.LoadIncarnations(ctx, term)
	if err != nil {
		return err
	}
	worker := cfg.Worker
	if worker == nil {
		worker = latest.Local{Path: cfg.Account}
	}
	var gcs []func() error
	for _, src := range []any{worker, cfg.Workers} {
		if w, ok := src.(interface{ Run(context.Context) }); ok {
			go w.Run(mctx)
		}
		if g, ok := src.(interface{ GC() error }); ok {
			gcs = append(gcs, g.GC)
		}
	}
	prog := &Program{
		Worker: worker, Instance: cfg.Instance, Env: cfg.WorkerEnv,
		Unseal: cfg.Unseal, User: cfg.User, ExtraEnv: cfg.ExtraEnv, Workers: cfg.Workers,
	}
	f := fleet.New(fleet.Config[Spec, Live]{
		Plane: state.PlaneTD, Instance: cfg.Instance, Epoch: term.Epoch(), Release: cfg.Release,
		WorkDir: cfg.WorkDir, Shim: cfg.Shim, ShimEnv: cfg.ShimEnv, Numbers: numbers, Program: prog,
		Started: cfg.Started, Log: cfg.Log,
	})
	defer f.Close()
	var policy agent.Policy = DefaultPolicy
	if cfg.Policy != nil {
		policy = cfg.Policy
	}
	p := &plane{
		inst: cfg.Instance, linger: cfg.Linger, kinds: cfg.Kinds, open: cfg.Open, endpoints: cfg.Endpoints,
		get: reader, w: term, log: cfg.Log, now: cfg.Now, pending: worker.Pending,
		workers: cfg.Workers, gcs: gcs,
	}
	return runner.Run(ctx, runner.Config[Entry, Spec, Live]{
		Term: term, Demand: src, Statuses: reader, Decode: decoder{inst: cfg.Instance}.Decode, Planner: p,
		Policy: policy, Fleet: f, Commit: p.commit, Sync: p.sync, Release: cfg.Release, WorkDir: cfg.WorkDir,
		LogRetain: runner.EffectiveLogRetain(cfg.LogRetain),
		Resync:    cfg.Resync, StaleAfter: cfg.StaleAfter, Log: cfg.Log, Now: cfg.Now,
	})
}

type writer interface {
	Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) error
	Delete(ctx context.Context, key string, opts ...clientv3.OpOption) error
	Txn(ctx context.Context, cmps []clientv3.Cmp, then, els []clientv3.Op) (*clientv3.TxnResponse, error)
}

type reader interface {
	Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error)
}

// plane is one term's planning and acks.
type plane struct {
	inst      string
	linger    time.Duration
	kinds     Kinds
	open      Opener
	endpoints map[string]Endpoint
	get       reader
	w         writer
	log       zerolog.Logger
	now       func() time.Time
	pending   func() string // why a new account worker cannot start (E12-D009); "" when it can
	workers   Workers
	gcs       []func() error // disk GC once per reconcile when workers come from a registry (E12-D015)

	loaded    bool
	acks      map[string]string
	lingering map[int64]time.Time
	specs     map[int64]Spec
	outcomes  map[string]outcome
	plans     map[agent.WorkerKey]agent.Plan[Spec, Live]
	// applied is the since_ns this term has already ensured for a scope key (E21-D066).
	applied map[string]int64
	// replaced marks scope keys whose unreadable value was overwritten, so the warning is once per term.
	replaced map[string]struct{}
}

// Plan returns the last commit. A stale step does not recompute it (E01-D009).
func (p *plane) Plan(agent.Demand[Entry]) map[agent.WorkerKey]agent.Plan[Spec, Live] {
	if p.plans == nil {
		return map[agent.WorkerKey]agent.Plan[Spec, Live]{}
	}
	return p.plans
}

func (p *plane) clock() time.Time {
	if p.now != nil {
		return p.now()
	}
	return time.Now()
}

// commit plans from the demand and the accounts. TD writes nothing before the plan: a restart
// rebuilds the owners from the demand, and a linger in progress starts over, which is harmless.
func (p *plane) commit(ctx context.Context, d agent.Demand[Entry], observed map[agent.WorkerKey]agent.Observed) error {
	if !p.loaded {
		if err := p.load(ctx); err != nil {
			return err
		}
		p.loaded = true
	}
	out := plan(planIn{
		now: p.clock(), linger: p.linger, kinds: p.kinds, open: p.open, endpoints: p.endpoints,
		demand: d, lingering: p.lingering, prev: p.specs, workers: p.workers, pending: p.pending, observed: observed,
	})
	if p.workers != nil {
		p.workers.Want(out.wanted)
	}
	p.lingering, p.specs, p.outcomes, p.plans = out.lingering, out.specs, out.outcomes, out.plans
	p.gcArtifacts()
	return nil
}

// gcArtifacts collects unpacked worker images once per reconcile (E12-D014, E12-D015). It is local file
// operations. A failure is a warning. A development binary has no GC.
func (p *plane) gcArtifacts() {
	for _, gc := range p.gcs {
		if err := gc(); err != nil {
			p.log.Warn().Err(err).Msg("artifact gc")
		}
	}
}

// load reads the acks this instance wrote, so the first sync writes only what changed.
func (p *plane) load(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	p.acks = map[string]string{}
	resp, err := p.get.Get(ctx, state.TDAckPrefix(p.inst), clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("td: acks: %w", err)
	}
	for _, kv := range resp.Kvs {
		p.acks[string(kv.Key)] = string(kv.Value)
	}
	return nil
}
