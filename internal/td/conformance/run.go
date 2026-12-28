//go:build unix

package conformance

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/tdsubject"
	"github.com/BullionBear/mftiko/internal/platform/conform"
	"github.com/BullionBear/mftiko/internal/platform/natsdev"
)

// The checks, in the order they run.
const (
	CheckControl   = "control"
	CheckView      = "view"
	CheckSubmit    = "submit"
	CheckAlign     = "align"
	CheckRepeat    = "idempotent"
	CheckReject    = "reject"
	CheckHalt      = "halt"
	CheckCancel    = "cancel"
	CheckBatch     = "batch_cancel"
	CheckFill      = "fill"
	CheckUnknown   = "unknown"
	CheckSnapshot  = "snapshot"
	CheckReconnect = "reconnect"
	CheckRestart   = "restart"
	CheckEvents    = "events"
	CheckBeat      = "beat"
	CheckNATS      = "permissions"
	CheckStop      = "stop"
	CheckSignal    = "sigterm"
	CheckEOF       = "eof"
	CheckBadInit   = "bad_init"
	CheckSecrets   = "secrets"
)

const (
	contract  = "tdctl.v1"
	instance  = "conform"
	apiID     = 4711
	firstLife = 7 // the incarnation of the main run: not 1, so that a constant is noticed

	soon      = 10 * time.Second
	graceMs   = 5000
	beatEvery = 2500 * time.Millisecond
	watch     = 5 * time.Second
	// quiet is how long nothing may happen where nothing should.
	quiet = 300 * time.Millisecond
)

// Hook acts on the venue. cid is the order it is about, for Lose.
type Hook func(ctx context.Context, pid int, cid string) error

// Config is one run. The orders are buys of Qty of Symbol: at Price, where they have to rest, and at Cross.
type Config struct {
	Command []string
	Env     []string // the worker's environment besides the platform's
	Symbol  symbol.Info
	Qty     float64
	Price   float64
	Cross   float64 // a price that fills at once; 0 skips the fill check
	// Init is what the worker gets besides its api_id, instance and NATS user: kind, params, credentials, hosts.
	Init *tdctlv1.InitPayload
	// Wait is how long the venue may take for one step. Zero is 30 seconds.
	Wait time.Duration
	// Disrupt cuts the worker off from its private events, and Restore lets it back. Without Restore the worker has to
	// come back by itself. Lose has the venue not answer the order cid, which is about to be placed. Nil skips a check.
	Disrupt, Restore, Lose Hook
}

// Run runs every check. An error means that the suite itself could not run.
func Run(ctx context.Context, cfg Config) (conform.Report, error) {
	switch {
	case len(cfg.Command) == 0:
		return conform.Report{}, errors.New("conformance: no worker command")
	case cfg.Symbol.ExchTicker == "" || !(cfg.Qty > 0) || !(cfg.Price > 0):
		return conform.Report{}, errors.New("conformance: a symbol, a quantity and a resting price are required: the suite places real orders")
	case !(cfg.Symbol.Filters[symbol.PriceTick] > 0):
		return conform.Report{}, errors.New("conformance: the symbol needs a price step")
	case !onGrid(cfg.Price, cfg.Symbol.Filters[symbol.PriceTick]):
		return conform.Report{}, fmt.Errorf("conformance: the price %v is not on the grid of %v", cfg.Price, cfg.Symbol.Filters[symbol.PriceTick])
	case cfg.Cross != 0 && cfg.Cross <= cfg.Price:
		return conform.Report{}, fmt.Errorf("conformance: the crossing price %v is below the resting one", cfg.Cross)
	}
	cfg.Wait = cmp.Or(cfg.Wait, 30*time.Second)
	if cfg.Init == nil {
		cfg.Init = &tdctlv1.InitPayload{}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &suite{cfg: cfg, ctx: ctx, life: firstLife - 1, cids: map[string]bool{}}
	var err error
	if s.nats, err = conform.StartNATS(natsdev.Options{}); err != nil {
		return conform.Report{}, err
	}
	defer s.nats.Close()
	s.ticker = cfg.Symbol.Ticker.String()
	if s.sym, err = conform.StartSYM(ctx, s.nats, nil, []symbol.Info{cfg.Symbol}); err != nil {
		return conform.Report{}, err
	}
	defer s.sym.Close()
	if err := s.strategy(); err != nil {
		return conform.Report{}, err
	}
	defer s.nc.Close()
	s.run()
	return s.report, nil
}

type suite struct {
	cfg    Config
	ctx    context.Context
	ticker string
	nats   *conform.NATS
	sym    *conform.SYM
	nc     *nats.Conn // a strategy's connection
	report conform.Report

	order, view string // subjects

	p      *conform.Proc // the worker that runs now
	all    []*conform.Proc
	cids   map[string]bool // the orders of this run
	life   uint32          // its incarnation
	seeds  []string        // what must not be logged
	lastID int64           // of the client order ids

	mu  sync.Mutex
	led *ledger // of the worker that runs now
}

func (s *suite) add(id, detail string) bool {
	st := conform.Pass
	if detail != "" {
		st = conform.Fail
	}
	s.report.Checks = append(s.report.Checks, conform.Check{ID: id, Status: st, Detail: detail})
	return detail == ""
}

func (s *suite) skip(why string, ids ...string) {
	for _, id := range ids {
		s.report.Checks = append(s.report.Checks, conform.Check{ID: id, Status: conform.Skip, Detail: why})
	}
}

// strategy connects as a session with this account would, with its subjects and no others.
func (s *suite) strategy() error {
	evt, err := tdsubject.Evt(instance, apiID)
	if err != nil {
		return err
	}
	if s.order, err = tdsubject.Order(instance, apiID); err != nil {
		return err
	}
	if s.view, err = tdsubject.View(instance, apiID); err != nil {
		return err
	}
	if s.nc, err = s.nats.Client("c0ffee", []string{s.order, s.view}, []string{evt}); err != nil {
		return err
	}
	if _, err = s.nc.Subscribe(evt, func(m *nats.Msg) { s.ledger().receive(m) }); err != nil {
		return err
	}
	return s.nc.Flush()
}

func (s *suite) ledger() *ledger {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.led
}

// spawn starts the next incarnation and returns its Init payload.
func (s *suite) spawn() ([]byte, error) {
	s.life++
	key := "account/" + strconv.Itoa(apiID)
	s.nc.Flush() //nolint:errcheck // what the last incarnation published has arrived, or never will
	s.mu.Lock()
	s.led = newLedger(key, s.life)
	s.mu.Unlock()
	signer, err := natsdev.LoadSigner(s.nats.Manifest.Account, s.nats.File(s.nats.Manifest.SigningKeyFile))
	if err != nil {
		return nil, err
	}
	token, seed, inbox, err := signer.AccountWorker(instance, apiID)
	if err != nil {
		return nil, err
	}
	s.seeds = append(s.seeds, token, seed)
	in := proto.CloneOf(s.cfg.Init)
	in.ApiId, in.TdInstance = apiID, instance
	in.Nats = &tdctlv1.NatsCredentials{UserJwt: token, Seed: seed, InboxPrefix: inbox}
	b, err := proto.Marshal(in)
	if err != nil {
		return nil, err
	}
	env := append([]string{
		"MFTIKO_NATS_URL=" + s.nats.URL(), "MFTIKO_PLANE=td", "MFTIKO_INSTANCE=" + instance,
		"MFTIKO_WORKER_KEY=" + key, "MFTIKO_INCARNATION=" + strconv.FormatUint(uint64(s.life), 10),
	}, s.cfg.Env...)
	p, err := conform.Start(s.cfg.Command, env)
	if err != nil {
		return nil, err
	}
	s.p, s.all = p, append(s.all, p)
	return b, nil
}

// sendInit sends what the TD agent sends: it gives Init and Start no deadline.
func sendInit(p *conform.Proc, payload []byte) error {
	return p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Init{Init: &workerv1.Init{Contract: contract, Payload: payload}}})
}

func isDone(v workerv1.Verb) func(conform.Frame) bool {
	return func(f conform.Frame) bool { return f.GetDone() != nil && f.GetDone().GetVerb() == v }
}

func accountReport(f conform.Frame) *tdctlv1.Report {
	if f.GetReport() == nil || f.GetReport().GetContract() != contract {
		return nil
	}
	r, err := conform.Decode[tdctlv1.Report](f.GetReport().GetPayload())
	if err != nil {
		return nil
	}
	return r
}

// bringUp takes a new worker to Stage(running), and says what went wrong on the way. (PROTOCOL §14.3.)
func (s *suite) bringUp(payload []byte) string {
	p := s.p
	fail := func(what string) string {
		if f, ok := p.Find(0, func(f conform.Frame) bool { return f.GetExiting() != nil }); ok {
			what += fmt.Sprintf("; Exiting %s (%q)", f.GetExiting().GetOutcome(), f.GetExiting().GetReason())
		}
		if t := p.Tail(); t != "" {
			what += "; output: " + t
		}
		return what
	}
	hello, ok := p.Find(soon, func(conform.Frame) bool { return true })
	if !ok || hello.GetHello() == nil {
		return fail("the first frame is not Hello")
	}
	if k := hello.GetHello().GetKind(); k != "account" {
		return fmt.Sprintf("Hello.kind is %q, want account", k)
	}
	for _, c := range []string{"worker.v1", contract, "td.v1"} {
		if !slices.Contains(hello.GetHello().GetContracts(), c) {
			return fmt.Sprintf("Hello.contracts %v has no %s", hello.GetHello().GetContracts(), c)
		}
	}
	if err := sendInit(p, payload); err != nil {
		return fail("Init: " + err.Error())
	}
	d, ok := p.Find(soon, isDone(workerv1.Verb_VERB_INIT))
	switch {
	case !ok:
		return fail("no Done(INIT)")
	case !d.GetDone().GetOk():
		return fail("Done(INIT, false): " + d.GetDone().GetError())
	}
	// Its subscription may still be on its way to the server.
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		_, e := s.ask(leverage(s.uid()))
		if e == "" {
			break
		}
		if time.Now().After(deadline) {
			return "td.view between Init and Start: " + e
		}
	}
	if _, err := s.nc.Request(s.order, nil, soon); !errors.Is(err, nats.ErrNoResponders) {
		return "td.order is served before Start has finished"
	}
	if err := p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Start{Start: &workerv1.Start{Contract: contract}}}); err != nil {
		return fail("Start: " + err.Error())
	}
	if d, ok = p.Find(s.cfg.Wait, isDone(workerv1.Verb_VERB_START)); !ok || !d.GetDone().GetOk() {
		why := "no Done(START, true)"
		if r := s.last(); r.GetReason() != "" {
			why += ": the last Report says " + r.GetReason()
		}
		return fail(why)
	}
	var ready *tdctlv1.Report
	for _, f := range p.Frames() {
		if f.GetDone() != nil && f.GetDone().GetVerb() == workerv1.Verb_VERB_START {
			break
		}
		if r := accountReport(f); r != nil {
			ready = r
		}
	}
	if short(ready.GetState()) != "READY" || ready.GetReconciledAtNs() == 0 {
		return "Done(START, true) came before a Report with state READY and reconciled_at_ns"
	}
	if _, ok := p.Find(soon, func(f conform.Frame) bool { return f.GetStage().GetName() == "running" }); !ok {
		return fail("no Stage(running)")
	}
	return ""
}

// last is the worker's latest Report.
func (s *suite) last() *tdctlv1.Report {
	frames := s.p.Frames()
	for i := len(frames) - 1; i >= 0; i-- {
		if r := accountReport(frames[i]); r != nil {
			return r
		}
	}
	return nil
}

// settle waits up to d until the latest Report satisfies ok.
func (s *suite) settle(d time.Duration, ok func(*tdctlv1.Report) bool) bool {
	for deadline := time.Now().Add(d); ; time.Sleep(5 * time.Millisecond) {
		if r := s.last(); r != nil && ok(r) {
			return true
		}
		if _, _, gone := s.p.Exited(); gone || time.Now().After(deadline) {
			return false
		}
	}
}

func (s *suite) uid() uint32 { return s.sym.Info(s.ticker).UID }

func (s *suite) run() {
	payload, err := s.spawn()
	if err != nil {
		s.add(CheckControl, err.Error())
		return
	}
	defer func() { s.p.Kill() }()
	defer func() { s.add(CheckSecrets, s.leaks()) }()
	if !s.add(CheckControl, s.bringUp(payload)) {
		s.skip("the worker did not start", CheckView, CheckSubmit, CheckAlign, CheckRepeat, CheckReject, CheckHalt, CheckCancel,
			CheckBatch, CheckFill, CheckUnknown, CheckSnapshot, CheckReconnect, CheckRestart, CheckEvents, CheckBeat, CheckNATS,
			CheckStop, CheckSignal, CheckEOF)
		s.p.Kill()
		s.badInit()
		return
	}
	started := time.Now()
	first := s.p
	s.add(CheckView, s.checkView())
	resting, detail := s.checkSubmit()
	if !s.add(CheckSubmit, detail) {
		s.skip("no order rests on the venue", CheckAlign, CheckRepeat, CheckReject, CheckHalt, CheckCancel, CheckBatch, CheckFill,
			CheckUnknown, CheckSnapshot, CheckReconnect, CheckRestart)
	} else {
		s.add(CheckAlign, s.checkAlign())
		s.add(CheckRepeat, s.checkRepeat(resting))
		s.add(CheckReject, s.checkReject())
		s.add(CheckHalt, s.checkHalt())
		s.add(CheckCancel, s.checkCancel(resting))
		s.add(CheckBatch, s.checkBatch())
		if s.cfg.Cross == 0 {
			s.skip("needs a price that fills (-cross)", CheckFill)
		} else {
			s.add(CheckFill, s.checkFill())
		}
		if s.cfg.Lose == nil {
			s.skip("needs a way to lose the answer to an order (-lose)", CheckUnknown)
		} else {
			s.add(CheckUnknown, s.checkUnknown())
		}
		s.add(CheckSnapshot, s.checkSnapshot())
		if s.cfg.Disrupt == nil {
			s.skip("needs a way to cut the worker's private events (-disrupt)", CheckReconnect)
		} else {
			s.add(CheckReconnect, s.checkReconnect())
		}
	}
	// What was watched all along, after everything that could disturb it.
	if left := watch - time.Since(started); left > 0 {
		time.Sleep(left)
	}
	events := s.ledger().problem()
	beat := first.Silence(beatEvery)
	if detail == "" {
		s.add(CheckRestart, s.checkRestart())
		events = cmp.Or(events, s.ledger().problem())
	}
	s.add(CheckEvents, events)
	s.add(CheckBeat, beat)
	s.add(CheckNATS, strings.Join(s.nats.Violations()[:min(3, len(s.nats.Violations()))], "; "))
	s.add(CheckStop, s.checkStop(detail == ""))
	s.add(CheckSignal, s.checkSignal())
	s.add(CheckEOF, s.checkEOF())
	s.badInit()
}

func (s *suite) leaks() string {
	secrets := append(slices.Clone(s.seeds), s.cfg.Init.GetCredentials().GetSecret(), s.cfg.Init.GetCredentials().GetPassphrase())
	for _, p := range s.all {
		if e := p.Leaks(secrets); e != "" {
			return e
		}
	}
	return ""
}

// sweep cancels what a check that broke off has left on the venue. It says nothing about the worker.
func (s *suite) sweep() {
	v, e := s.recon()
	if e != "" {
		return
	}
	for _, o := range v.GetRecon().GetOpenOrders() {
		if cid := o.GetClientOrderId(); s.cids[cid] {
			s.cancelled(cid)
		}
	}
}

// respawn ends the worker that runs, if it still does, and brings up the next incarnation.
func (s *suite) respawn() string {
	s.p.Kill()
	payload, err := s.spawn()
	if err != nil {
		return err.Error()
	}
	return s.bringUp(payload)
}

// checkStop: an orderly end, which leaves the orders alone. They are the strategies', and a worker is stopped for a
// new version too.
func (s *suite) checkStop(trades bool) string {
	cid := ""
	if trades {
		var e string
		if cid, e = s.rest(); e != "" {
			return e
		}
	}
	if err := s.p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Stop{Stop: &workerv1.Stop{Reason: "conformance", GraceMs: graceMs}}}); err != nil {
		return "Stop: " + err.Error()
	}
	if !s.p.Wait(graceMs * time.Millisecond) {
		return fmt.Sprintf("still running %d ms after Stop", graceMs)
	}
	if e := s.p.Ending(commonv1.Outcome_OUTCOME_DONE, true, 0); e != "" {
		return e
	}
	if e := s.respawn(); e != "" {
		return "the incarnation after it: " + e
	}
	if !trades {
		return ""
	}
	r, e := s.recon()
	if e != "" {
		return e
	}
	if open(r.GetRecon(), cid) == nil {
		return "Stop took the open order " + cid + " with it, or the next incarnation does not find it"
	}
	return s.cancelled(cid)
}

func (s *suite) checkSignal() string {
	if _, _, gone := s.p.Exited(); gone { // the check before it broke off
		if e := s.respawn(); e != "" {
			return e
		}
	}
	s.sweep()
	s.p.Signal(syscall.SIGTERM) //nolint:errcheck // Wait says so
	if !s.p.Wait(graceMs * time.Millisecond) {
		return "still running 5 s after SIGTERM"
	}
	return s.p.Ending(commonv1.Outcome_OUTCOME_DONE, true, 0)
}

func (s *suite) checkEOF() string {
	if e := s.respawn(); e != "" {
		return e
	}
	s.p.CloseCtl()
	if !s.p.Wait(graceMs * time.Millisecond) {
		return "still running 5 s after fd 3 was closed: its shim is gone, and nobody will stop it"
	}
	return ""
}

func (s *suite) badInit() {
	s.add(CheckBadInit, func() string {
		s.p.Kill()
		if _, err := s.spawn(); err != nil {
			return err.Error()
		}
		if _, ok := s.p.Find(soon, func(f conform.Frame) bool { return f.GetHello() != nil }); !ok {
			return "no Hello"
		}
		if err := sendInit(s.p, []byte{0xff, 0xff, 0xff}); err != nil {
			return "Init: " + err.Error()
		}
		d, ok := s.p.Find(soon, isDone(workerv1.Verb_VERB_INIT))
		if !ok || d.GetDone().GetOk() {
			return "a payload that is not an InitPayload did not get Done(INIT, false)"
		}
		if !s.p.Wait(graceMs * time.Millisecond) {
			return "still running after Done(INIT, false)"
		}
		return s.p.Ending(commonv1.Outcome_OUTCOME_INIT_FAILED, false, 10)
	}())
}

// tick is the price step of the symbol.
func (s *suite) tick() float64 { return s.cfg.Symbol.Filters[symbol.PriceTick] }

func onGrid(v, step float64) bool {
	n := v / step
	return math.Abs(n-math.Round(n)) < 1e-6
}
