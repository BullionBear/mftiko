//go:build unix

package conformance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/conform"
	"github.com/BullionBear/mftiko/internal/platform/natsdev"
	"github.com/BullionBear/mftiko/internal/sts"
	"github.com/BullionBear/mftiko/internal/sts/issuer"
)

// The checks, in the order they run.
const (
	CheckControl   = "control"
	CheckFeeds     = "feeds"
	CheckEnvelope  = "envelope"
	CheckEvents    = "events"
	CheckBook      = "book"
	CheckTape      = "tape"
	CheckSnapshot  = "snapshot"
	CheckView      = "view"
	CheckHalt      = "halt"
	CheckRelist    = "relist"
	CheckResub     = "resubscribe"
	CheckReconnect = "reconnect"
	CheckBeat      = "beat"
	CheckNATS      = "permissions"
	CheckSecrets   = "secrets"
	CheckStop      = "stop"
	CheckSignal    = "sigterm"
	CheckEOF       = "eof"
	CheckBadInit   = "bad_init"
)

const (
	contract  = "mdctl.v1"
	instance  = "conform"
	sourceID  = "00000000000000c0"
	sessionID = "c0ffee"
	lastEpoch = 41 // InitPayload.conn_epoch: the worker's first connection is 42

	soon      = 10 * time.Second // a step of C4, a Report after a change, a view reply
	graceMs   = 5000
	beatEvery = 2500 * time.Millisecond // the longest silence: a Beat a second, and room for a busy host
	watch     = 5 * time.Second         // the shortest main run
)

// Config is one run.
type Config struct {
	Command []string
	// Env is the worker's environment besides the platform's, as the manifest's env would be.
	Env []string
	// Feeds are what the worker is asked for. Each must publish within Wait. With an orderbook_delta feed the book
	// checks run, and with a trade, aggtrade or liquidation feed the tape checks.
	Feeds []string
	// Refused is a feed the worker must answer REJECTED. Empty is a topic that does not exist on the first ticker.
	Refused     string
	Params      []byte
	Credentials *mdctlv1.Credentials
	// Symbols are SYM's rows. A ticker of Feeds that has none gets a plain row.
	Symbols []symbol.Info
	// Wait is how long the worker may take to subscribe, and each feed to publish. Zero is 30 seconds.
	Wait time.Duration
	// Disrupt breaks the connection of the worker with this pid to its source. Nil skips the reconnect check.
	Disrupt func(ctx context.Context, pid int) error
	// BuiltIn is the Init of mftiko-md-conn: it gets its instance's credentials file and publishes without a
	// source_id. Nil is a declared worker.
	BuiltIn *mdctlv1.InitPayload
}

// DefaultFeeds are asked for when Config.Feeds is empty.
var DefaultFeeds = []string{"trade.Binance_Spot_BTCUSDT", "orderbook_delta.Binance_Spot_BTCUSDT"}

// Run runs every check. An error means that the suite itself could not run.
func Run(ctx context.Context, cfg Config) (conform.Report, error) {
	if len(cfg.Command) == 0 {
		return conform.Report{}, errors.New("conformance: no worker command")
	}
	if len(cfg.Feeds) == 0 {
		cfg.Feeds = DefaultFeeds
	}
	if cfg.Refused == "" {
		_, ticker, _ := strings.Cut(cfg.Feeds[0], ".")
		cfg.Refused = "conformance_no_such_topic." + ticker
	}
	if cfg.Wait <= 0 {
		cfg.Wait = 30 * time.Second
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &suite{cfg: cfg, root: instance + "." + sourceID}
	if cfg.BuiltIn != nil {
		s.root = instance
	}
	var err error
	if s.nats, err = conform.StartNATS(natsdev.Options{MDInsts: []string{instance}}); err != nil {
		return conform.Report{}, err
	}
	defer s.nats.Close()
	if s.sym, err = startSYM(ctx, s.nats, append(slices.Clone(cfg.Feeds), cfg.Refused), cfg.Symbols); err != nil {
		return conform.Report{}, err
	}
	defer s.sym.nc.Close()
	if err := s.session(); err != nil {
		return conform.Report{}, err
	}
	defer s.nc.Close()
	s.main(ctx)
	s.ends()
	return s.report, nil
}

type suite struct {
	cfg    Config
	root   string
	nats   *conform.NATS
	sym    *symTable
	nc     *nats.Conn // a strategy's connection: it reads feeds and asks for views
	mon    *monitor
	report conform.Report
	p      *conform.Proc // the worker the main run is about
	live   int
	seeds  []string // what must not be logged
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

// session connects as a strategy that declared these feeds would (E24-D004): the subjects and the permissions are
// the platform's own.
func (s *suite) session() error {
	spec := &sessionv1.SessionSpec{}
	if s.cfg.BuiltIn == nil {
		spec.Sources = []*sessionv1.SourceDecl{{Name: "worker", Id: sourceID}}
	}
	for _, f := range s.cfg.Feeds {
		d := &sessionv1.FeedDecl{Feed: f, MdInstance: instance}
		if s.cfg.BuiltIn == nil {
			d.Source = "worker"
		}
		spec.Feeds = append(spec.Feeds, d)
	}
	perms, err := sts.SessionPermissions(sessionID, spec, func(string) string { return instance })
	if err != nil {
		return err
	}
	signer, err := s.nats.Signer()
	if err != nil {
		return err
	}
	token, seed, err := issuer.SignSession(sessionID, perms, signer.AccountPublic(), signer.SigningKey())
	if err != nil {
		return err
	}
	if s.nc, err = nats.Connect(s.nats.URL(), nats.UserJWTAndSeed(token, seed), nats.CustomInboxPrefix("_INBOX_"+sessionID), nats.Name("conformance-session")); err != nil {
		return err
	}
	s.mon = newMonitor("md.v1.f."+s.root+".", s.epoch, s.uidOK)
	for _, f := range s.cfg.Feeds {
		sub, err := s.nc.Subscribe("md.v1.f."+s.root+"."+f, s.mon.receive)
		if err != nil {
			return err
		}
		if err := sub.SetPendingLimits(-1, -1); err != nil {
			return err
		}
	}
	return s.nc.Flush()
}

// uids are what a ticker's UID was and is: a message published just before a relist still has the old one.
func (s *suite) uidOK(ticker string, uid uint32) bool {
	now := s.sym.uid(ticker)
	return uid != 0 && (uid == now || uid == now-relistStep)
}

// spawn starts a worker and returns its Init payload.
func (s *suite) spawn() (*conform.Proc, []byte, error) {
	env := append([]string{"MFTIKO_NATS_URL=" + s.nats.URL()}, s.cfg.Env...)
	init := &mdctlv1.InitPayload{}
	if s.cfg.BuiltIn != nil {
		init = proto.CloneOf(s.cfg.BuiltIn)
		env = append(env, "MFTIKO_NATS_CREDS="+s.nats.File(s.nats.Manifest.MD[0].Creds))
	} else {
		key := s.nats.Manifest.MDSources[0]
		signer, err := natsdev.LoadSourceSigner(s.nats.Manifest.Account, s.nats.File(key.SigningKeyFile))
		if err != nil {
			return nil, nil, err
		}
		token, seed, inbox, err := signer.Source(sourceID)
		if err != nil {
			return nil, nil, err
		}
		s.seeds = append(s.seeds, seed, token)
		init.Params, init.Credentials = s.cfg.Params, s.cfg.Credentials
		init.FeedPrefix, init.ViewPrefix = "md.v1.f."+s.root, "md.v1.view."+s.root
		init.Nats = &mdctlv1.NatsCredentials{UserJwt: token, Seed: seed, InboxPrefix: inbox}
	}
	init.MdInstance, init.ConnEpoch = instance, lastEpoch
	b, err := proto.Marshal(init)
	if err != nil {
		return nil, nil, err
	}
	p, err := conform.Start(s.cfg.Command, env)
	return p, b, err
}

func sendInit(p *conform.Proc, payload []byte) error {
	return p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Init{Init: &workerv1.Init{
		Contract: contract, Payload: payload, DeadlineMs: uint32(soon.Milliseconds()),
	}}})
}

func isDone(v workerv1.Verb) func(conform.Frame) bool {
	return func(f conform.Frame) bool { return f.GetDone().GetVerb() == v && f.GetDone() != nil }
}

// bringUp takes a worker to Stage(running), and says what went wrong on the way.
func (s *suite) bringUp(p *conform.Proc, payload []byte) string {
	fail := func(what string) string {
		if t := p.Tail(); t != "" {
			what += "; output: " + t
		}
		return what
	}
	hello, ok := p.Find(soon, func(f conform.Frame) bool { return true })
	if !ok || hello.GetHello() == nil {
		return fail("the first frame is not Hello")
	}
	if k := hello.GetHello().GetKind(); k != "conn" {
		return fmt.Sprintf("Hello.kind is %q, want conn", k)
	}
	for _, c := range []string{"worker.v1", contract, "md.v1"} {
		if !slices.Contains(hello.GetHello().GetContracts(), c) {
			return fmt.Sprintf("Hello.contracts %v has no %s", hello.GetHello().GetContracts(), c)
		}
	}
	if err := sendInit(p, payload); err != nil {
		return fail("Init: " + err.Error())
	}
	d, ok := p.Find(soon, isDone(workerv1.Verb_VERB_INIT))
	if !ok {
		return fail("no Done(INIT)")
	}
	if !d.GetDone().GetOk() {
		return fail("Done(INIT, false): " + d.GetDone().GetError())
	}
	if err := p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Start{Start: &workerv1.Start{
		Contract: contract, DeadlineMs: uint32(soon.Milliseconds()),
	}}}); err != nil {
		return fail("Start: " + err.Error())
	}
	if d, ok = p.Find(soon, isDone(workerv1.Verb_VERB_START)); !ok || !d.GetDone().GetOk() {
		return fail("no Done(START, true)")
	}
	if _, ok := p.Find(soon, func(f conform.Frame) bool { return f.GetStage().GetName() == "running" }); !ok {
		return fail("no Stage(running)")
	}
	return ""
}

func (s *suite) main(ctx context.Context) {
	p, payload, err := s.spawn()
	if err != nil {
		s.add(CheckControl, err.Error())
		return
	}
	s.p = p
	defer p.Kill()
	if !s.add(CheckControl, s.bringUp(p, payload)) {
		s.skip("the worker did not start", CheckFeeds, CheckEnvelope, CheckEvents, CheckBook, CheckTape, CheckSnapshot,
			CheckView, CheckHalt, CheckRelist, CheckResub, CheckReconnect, CheckBeat, CheckNATS, CheckSecrets, CheckStop)
		return
	}
	all := append(slices.Clone(s.cfg.Feeds), s.cfg.Refused)
	feeds := s.checkFeeds(all)
	if _, _, gone := p.Exited(); gone && feeds != "" {
		if f, ok := p.Find(0, func(f conform.Frame) bool { return f.GetExiting() != nil }); ok {
			feeds += fmt.Sprintf("; Exiting %s (%q)", f.GetExiting().GetOutcome(), f.GetExiting().GetReason())
		}
		feeds += "; the worker ended, output: " + p.Tail()
	}
	served := s.add(CheckFeeds, feeds)
	quiet := ""
	if served {
		quiet = s.publishing(3, 0)
	}
	if quiet == "" && served {
		s.books()
		s.tapes()
		s.add(CheckView, s.checkOtherViews())
		s.add(CheckHalt, s.checkHalt())
		s.add(CheckRelist, s.checkRelist())
		s.add(CheckResub, s.checkResubscribe(all))
		if s.cfg.Disrupt == nil {
			s.skip("needs a way to break the worker's connection (-disrupt)", CheckReconnect)
		} else {
			s.add(CheckReconnect, s.checkReconnect(ctx))
		}
	} else {
		why := "the worker does not serve its feeds"
		s.skip(why, CheckBook, CheckTape, CheckSnapshot, CheckView, CheckHalt, CheckRelist, CheckResub, CheckReconnect)
	}
	// What was watched all along is judged after everything that could disturb it.
	if e := s.mon.first(func(l *feedLog) string { return l.envelopeErr }); e != "" || !served {
		s.add(CheckEnvelope, firstOf(e, "nothing was published"))
	} else {
		s.add(CheckEnvelope, "")
	}
	s.add(CheckEvents, firstOf(s.mon.first(func(l *feedLog) string { return l.eventErr }), quiet, map[bool]string{false: "nothing was published"}[served]))
	// Long enough for a missing Beat to show.
	if hello := p.Frames()[0].At; time.Since(hello) < watch {
		time.Sleep(watch - time.Since(hello))
	}
	stopErr := s.stop(p)
	s.add(CheckBeat, beats(p))
	s.add(CheckNATS, strings.Join(first(s.nats.Violations(), 3), "; "))
	s.add(CheckSecrets, s.leaks(p))
	s.add(CheckStop, stopErr)
}

func firstOf(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}

func first(s []string, n int) []string { return s[:min(n, len(s))] }

// stop asks the worker to end and checks how it does (PROTOCOL §5.3).
func (s *suite) stop(p *conform.Proc) string {
	if err := p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Stop{Stop: &workerv1.Stop{Reason: "conformance", GraceMs: graceMs}}}); err != nil {
		return "Stop: " + err.Error()
	}
	if !p.Wait(graceMs * time.Millisecond) {
		return fmt.Sprintf("still running %d ms after Stop", graceMs)
	}
	return p.Ending(commonv1.Outcome_OUTCOME_DONE, true, 0)
}

// ends are the endings that need a worker of their own.
func (s *suite) ends() {
	run := func(id string, f func(p *conform.Proc, payload []byte) string) {
		p, payload, err := s.spawn()
		if err != nil {
			s.add(id, err.Error())
			return
		}
		defer p.Kill()
		s.add(id, f(p, payload))
	}
	run(CheckSignal, func(p *conform.Proc, payload []byte) string {
		if e := s.bringUp(p, payload); e != "" {
			return e
		}
		p.Signal(syscall.SIGTERM) //nolint:errcheck // Wait says so
		if !p.Wait(graceMs * time.Millisecond) {
			return "still running 5 s after SIGTERM"
		}
		return p.Ending(commonv1.Outcome_OUTCOME_DONE, true, 0)
	})
	run(CheckEOF, func(p *conform.Proc, payload []byte) string {
		if e := s.bringUp(p, payload); e != "" {
			return e
		}
		p.CloseCtl()
		if !p.Wait(graceMs * time.Millisecond) {
			return "still running 5 s after fd 3 was closed: its shim is gone, and nobody will stop it"
		}
		return ""
	})
	run(CheckBadInit, func(p *conform.Proc, _ []byte) string {
		if _, ok := p.Find(soon, func(f conform.Frame) bool { return f.GetHello() != nil }); !ok {
			return "no Hello"
		}
		if err := sendInit(p, []byte{0xff, 0xff, 0xff}); err != nil {
			return "Init: " + err.Error()
		}
		d, ok := p.Find(soon, isDone(workerv1.Verb_VERB_INIT))
		if !ok || d.GetDone().GetOk() {
			return "a payload that is not an InitPayload did not get Done(INIT, false)"
		}
		if !p.Wait(graceMs * time.Millisecond) {
			return "still running after Done(INIT, false)"
		}
		return p.Ending(commonv1.Outcome_OUTCOME_INIT_FAILED, false, 10)
	})
}

// beats looks for the longest silence between Hello and the end (PROTOCOL §13.3).
func beats(p *conform.Proc) string {
	var last time.Time
	n, worst := 0, time.Duration(0)
	for _, f := range p.Frames() {
		switch {
		case f.GetHello() != nil:
			last = f.At
		case f.GetBeat() != nil, f.GetExiting() != nil:
			worst = max(worst, f.At.Sub(last))
			last = f.At
			n++
		}
	}
	switch {
	case n < 2:
		return "no Beat"
	case worst > beatEvery:
		return fmt.Sprintf("%s without a Beat", worst.Round(time.Millisecond))
	}
	return ""
}

func (s *suite) leaks(p *conform.Proc) string {
	secrets := s.seeds
	if c := s.cfg.Credentials; c != nil {
		secrets = append(slices.Clone(secrets), c.GetSecret(), c.GetPassphrase())
	}
	log := p.Output()
	for _, x := range secrets {
		if len(x) > 3 && strings.Contains(log, x) {
			return "the worker's output has a credential from Init"
		}
	}
	return ""
}
