package daemon

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/controller"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// Defaults of Config. Zero selects them (E13-D018, E13-D010).
const (
	// DefaultStaleAfter is how old the mirror's LastContact may be before the
	// view is stale (E13-D006, W9). It matches the agent's default.
	DefaultStaleAfter = 15 * time.Second
	// DefaultResync is how often the reconcile loop runs with nothing else
	// waking it (E13-D010). A mirror change does not wait for it (E13-D019).
	DefaultResync = 60 * time.Second
	// staleRetry is how soon a round follows one that found the store unsynced or stale: hearing from the store again
	// changes no key, so the mirror does not signal it.
	staleRetry = time.Second
)

// Stats counts the reconcile loop.
type Stats struct {
	Rounds         int // rounds finished
	Full           int // rounds the resync timer, or the election round, asked for
	Undecodable    int // keys in the current view
	DecodeFailures int // key versions that failed to decode, each counted once
}

// intake mirrors the whole keyspace and publishes the view.
type intake struct {
	ctx    context.Context
	cancel context.CancelFunc
	term   *state.Term
	st     *state.Store
	log    zerolog.Logger
	now    func() time.Time
	opt    state.MirrorOptions
	planes map[string]string // the plane of every instance except the controller (E13-D017, E13-D027)
	// derive runs after each snapshot. The bool is the election round or a
	// resync tick (E13-D010): orphan removal runs only then. The time is the next
	// deps deadline, or zero when nothing is waiting (E13-D031). Nil until Start
	// wires it, which is before the loop starts.
	derive func(controller.View, bool) time.Time

	staleAfter time.Duration
	resync     time.Duration
	mirror     atomic.Pointer[state.Mirror]

	dirty atomic.Bool
	wake  chan struct{}

	wg sync.WaitGroup

	mu         sync.Mutex
	view       controller.View
	stats      Stats
	logged     map[string]int64                  // undecodable key -> mod revision last warned
	drifted    map[string]int64                  // session ref -> spec revision last warned (E13-D022)
	issued     map[string]int64                  // session demand key -> issued_at_ns this term already wrote (E13-D002)
	posted     map[string]*statev1.SessionDemand // session demand key -> last value this term posted (E13-D037)
	noted      bool                              // the store's staleness has been logged
	minBackoff time.Duration
	maxBackoff time.Duration
}

func newIntake(parent context.Context, term *state.Term, st *state.Store, cfg Config, now func() time.Time, log zerolog.Logger) *intake {
	if cfg.StaleAfter == 0 {
		cfg.StaleAfter = DefaultStaleAfter
	}
	if cfg.Resync == 0 {
		cfg.Resync = DefaultResync
	}
	ctx, cancel := context.WithCancel(parent)
	in := &intake{
		ctx: ctx, cancel: cancel, term: term, st: st, log: log, now: now, opt: cfg.Mirror,
		staleAfter: cfg.StaleAfter, resync: cfg.Resync,
		wake:    make(chan struct{}, 1),
		logged:  map[string]int64{},
		drifted: map[string]int64{},
		issued:  map[string]int64{},
		posted:  map[string]*statev1.SessionDemand{},
		planes:  map[string]string{},
		view:    controller.Assemble(nil),
	}
	in.view.Stale = true
	for name, p := range cfg.Planes {
		in.planes[name] = string(p)
	}
	if in.opt.Log == nil {
		in.opt.Log = &in.log
	}
	in.minBackoff = in.opt.MinBackoff
	if in.minBackoff == 0 {
		in.minBackoff = state.DefaultMirrorMinBackoff
	}
	in.maxBackoff = in.opt.MaxBackoff
	if in.maxBackoff == 0 {
		in.maxBackoff = state.DefaultMirrorMaxBackoff
	}
	if in.maxBackoff < in.minBackoff {
		in.maxBackoff = in.minBackoff
	}
	return in
}

// start runs the mirror and the reconcile loop. derive must already be set.
func (in *intake) start() {
	in.wg.Add(2)
	go in.loop()
	go in.runMirror()
}

// stop ends the mirror and the reconcile loop and waits until they return.
func (in *intake) stop() {
	in.cancel()
	in.wg.Wait()
}

func (c *Controller) View() controller.View {
	v, _ := c.reading()
	return v
}

func (c *Controller) Stats() Stats {
	_, s := c.reading()
	return s
}

func (c *Controller) reading() (controller.View, Stats) {
	c.intake.mu.Lock()
	defer c.intake.mu.Unlock()
	return c.intake.view, c.intake.stats
}

func (in *intake) loop() {
	defer in.wg.Done()
	tick := time.NewTicker(in.resync)
	defer tick.Stop()
	// deps wakes a round at the earliest deps deadline. A nil channel is never
	// selected, which is the state when nothing is waiting (E13-D031).
	var deps *time.Timer
	var depsC <-chan time.Time
	stopDeps := func() {
		if deps == nil {
			return
		}
		if !deps.Stop() {
			select {
			case <-deps.C:
			default:
			}
		}
		deps = nil
		depsC = nil
	}
	defer stopDeps()
	armDeps := func(at time.Time) {
		stopDeps()
		if at.IsZero() {
			return
		}
		d := at.Sub(in.now())
		if d < 0 {
			d = 0
		}
		deps = time.NewTimer(d)
		depsC = deps.C
	}
	full := true // the election round is a full resync, before any derived write (E13-D010)
	for {
		if in.stopped() {
			return
		}
		// Cleared before the read, so a notify during the round sets it again
		// and the next round runs at once (E13-D019).
		in.dirty.Store(false)
		next := in.reconcile(full)
		full = false
		if in.dirty.Load() {
			select {
			case <-tick.C:
				full = true
			default:
			}
			continue
		}
		armDeps(next)
		select {
		case <-in.ctx.Done():
			return
		case <-in.term.Done():
			return
		case <-in.wake:
		case <-tick.C:
			full = true
		case <-depsC:
		}
	}
}

func (in *intake) stopped() bool {
	select {
	case <-in.ctx.Done():
		return true
	case <-in.term.Done():
		return true
	default:
		return false
	}
}

func (in *intake) reconcile(full bool) time.Time {
	v, fails := in.read()
	in.publish(v, full, fails)
	if !v.Fresh() {
		return in.now().Add(staleRetry)
	}
	// The snapshot is the relist. Derivation, the gate and lifecycle run on
	// this round's view, after it is published, so a new leader compares
	// before it writes (N6, E13-D019). full selects the orphan scan (N5, E13-D010).
	if in.derive == nil {
		return time.Time{}
	}
	return in.derive(v, full)
}

// read is the view of the mirror as it stands: the keys of each instance in the deployment, classified, and the retired
// ones. Keys of other instances are ignored.
func (in *intake) read() (controller.View, []failure) {
	m := in.mirror.Load()
	if m == nil {
		v := controller.Assemble(nil)
		v.Stale = true
		return v, nil
	}
	synced := false
	select {
	case <-m.Synced():
		synced = true
	default:
	}
	contact := m.LastContact() // before the snapshot: the snapshot is at least that new
	snap := m.Snapshot()
	byInst := map[string]map[string]state.Entry{}
	var retired []string
	for key, e := range snap.Entries {
		if inst, ok := state.RetiredInstance(key); ok {
			if _, known := in.planes[inst]; known {
				retired = append(retired, inst)
			}
			continue
		}
		p, inst, err := state.Owner(key)
		if err != nil || in.planes[inst] != string(p) {
			continue
		}
		if byInst[inst] == nil {
			byInst[inst] = map[string]state.Entry{}
		}
		byInst[inst][key] = e
	}
	var snaps []controller.Snapshot
	var fails []failure
	for _, inst := range slices.Sorted(maps.Keys(byInst)) {
		body, bad := classify(state.Plane(in.planes[inst]), inst, byInst[inst])
		body.Plane = in.planes[inst]
		body.Instance = inst
		snaps = append(snaps, body)
		fails = append(fails, bad...)
	}
	v := controller.Assemble(snaps)
	for _, inst := range retired {
		v.Retired[inst] = struct{}{}
	}
	v.Synced = synced
	v.Stale = !synced || contact.IsZero() || in.now().Sub(contact) > in.staleAfter
	if synced {
		v.Rev = snap.Rev
	}
	return v, fails
}

func (in *intake) publish(v controller.View, full bool, fails []failure) {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.noteFailures(fails, len(v.Undecodable))
	in.noteStale(v)
	in.view = v
	in.stats.Rounds++
	if full {
		in.stats.Full++
	}
	in.stats.Undecodable = len(v.Undecodable)
}

func (in *intake) noteFailures(fails []failure, n int) {
	cur := make(map[string]int64, len(fails))
	for _, f := range fails {
		cur[f.key] = f.mod
		if prev, ok := in.logged[f.key]; ok && prev == f.mod {
			continue
		}
		in.logged[f.key] = f.mod
		in.stats.DecodeFailures++
		in.log.Warn().Str("key", f.key).Int64("mod_revision", f.mod).Err(f.err).
			Int("undecodable", n).Msg("undecodable value")
	}
	for k := range in.logged {
		if _, ok := cur[k]; !ok {
			delete(in.logged, k)
		}
	}
}

// noteDrifts logs each session once per spec revision while its assignment
// stays on an older revision (E13-D022). A later revision logs again; a session
// that stops drifting is forgotten, so a repeat of the same revision logs too.
func (in *intake) noteDrifts(ds []controller.Drift) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := make(map[string]int64, len(ds))
	for _, d := range ds {
		ref := controller.SessionRef(d.Instance, d.Session)
		cur[ref] = d.SpecRev
		if prev, ok := in.drifted[ref]; ok && prev == d.SpecRev {
			continue
		}
		in.drifted[ref] = d.SpecRev
		in.log.Warn().Str("instance", d.Instance).Str("session", d.Session).
			Int64("spec_revision", d.SpecRev).Int64("assignment_revision", d.Have).
			Msg("spec revision changed; demands left as stored")
	}
	for ref := range in.drifted {
		if _, ok := cur[ref]; !ok {
			delete(in.drifted, ref)
		}
	}
}

func (in *intake) noteStale(v controller.View) {
	if in.noted && in.view.Stale == v.Stale {
		return
	}
	in.noted = true
	ev := in.log.Info()
	if v.Stale {
		ev = in.log.Warn()
	}
	ev.Bool("stale", v.Stale).Bool("synced", v.Synced).Int64("rev", v.Rev).Msg("store staleness")
}

func (in *intake) kick() {
	in.dirty.Store(true)
	select {
	case in.wake <- struct{}{}:
	default:
	}
}

func (in *intake) runMirror() {
	defer in.wg.Done()
	bo := in.minBackoff
	for {
		if in.stopped() {
			return
		}
		r, err := in.st.Reader(in.ctx)
		if err != nil {
			if in.stopped() {
				return
			}
			in.log.Warn().Err(err).Msg("mirror dial")
			if !in.sleep(bo) {
				return
			}
			bo = min(bo*2, in.maxBackoff)
			continue
		}
		m, err := state.NewMirror(r, state.Root+"/", in.opt)
		if err != nil {
			in.log.Error().Err(err).Msg("mirror")
			return
		}
		in.mirror.Store(m)
		in.wg.Add(1)
		go in.watchNotify(m)
		_ = m.Run(in.ctx)
		return
	}
}

func (in *intake) watchNotify(m *state.Mirror) {
	defer in.wg.Done()
	for {
		select {
		case <-in.ctx.Done():
			return
		case <-in.term.Done():
			return
		case <-m.Notify():
			in.kick()
		}
	}
}

func (in *intake) sleep(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-in.ctx.Done():
		return false
	case <-in.term.Done():
		return false
	}
}
