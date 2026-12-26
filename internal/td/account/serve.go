package account

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/wire/c4"
	"github.com/BullionBear/mftiko/contract/wire/tdsubject"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/exchange/transport"
)

// Contract is the C5 contract this worker speaks (PROTOCOL §6.3).
const Contract = "tdctl.v1"

// Contracts is Hello.contracts, the same list as a TD artifact's manifest (PROTOCOL §14.2, §14.3).
func Contracts() []string { return []string{"worker.v1", Contract, "td.v1"} }

// Reasons the worker gives: in Report.reason, and as the reason of an INIT_FAILED or CRASHED
// ending. The TD agent's Policy does not restart a worker that ended with ReasonAuth or
// ReasonHedgeMode (E06-D008).
const (
	ReasonAuth            = "auth"             // the venue refused the credentials
	ReasonHedgeMode       = "hedge_mode"       // the account holds long and short apart, found at Start (E06-D007, E06-D016)
	ReasonKindUnsupported = "kind_unsupported" // an account kind phase 1 does not run (E06-D014)
	ReasonStreamLost      = "stream_lost"      // the events connection dropped (DEGRADED, E06-D003)
)

// ServeConfig is the process around one account worker. The binary fills it from its flags and
// the exchange registry; tests pass fakes.
type ServeConfig struct {
	// Kinds returns an account kind by name; false when it is unknown.
	Kinds func(name string) (exchange.AccountKind, bool)
	// Doer sends the REST Calls. Net dials the websockets; nil connects directly.
	Doer exchange.Doer
	Net  *transport.Net
	// Connect opens the account's NATS with the credentials Init carries (E06-D011), and loads the
	// symbol table of the venue the account trades. Its error is the INIT_FAILED reason, so it must
	// not quote the credentials. The Env is closed when the worker ends.
	Connect func(ctx context.Context, creds *tdctlv1.NatsCredentials, venue string) (*Env, error)
	// WorkerKey and Incarnation are the worker's identity (MFTIKO_WORKER_KEY, MFTIKO_INCARNATION):
	// td.evt's source, and Recon's incarnation.
	WorkerKey   string
	Incarnation uint32
	// Now is the clock that signs requests and stamps recons. Nil is time.Now.
	Now func() time.Time
	// After waits for a query. Nil is time.After. Tests pass a fake clock.
	After func(time.Duration) <-chan time.Time
	// Validity is the default order window (E06-D020). Zero is exchange.DefaultValidity. It must be
	// whole milliseconds from 1ms to exchange.MaxValidity; AccountConfig.Window checks it.
	Validity time.Duration
	// ClockSkew is added to the query deadline. Zero is 1s (E06-D020).
	ClockSkew time.Duration
	// RateHold is how long to pause sends after a 429 or 418 that names neither Retry-After nor a
	// reset time. Zero is 1 minute (E04-D020).
	RateHold time.Duration
	// RetryAfter and RetryMax bound the waits between failed dials and failed recons: the first
	// waits RetryAfter, each next one twice as long, up to RetryMax. Zero is 1s and 30s.
	RetryAfter time.Duration
	RetryMax   time.Duration
	// ReadyTimeout bounds a connection's dial and logon, until the codec reports Ready. Zero is
	// 10s.
	ReadyTimeout time.Duration
	// onOrders is called on the account goroutine after it has recorded that the orders connection
	// is up or down. Nil in production. Tests wait on it instead of the socket accept.
	onOrders func(up bool)
	Log      *zerolog.Logger // nil discards
	Release  string          // Hello.release
}

// Env is the account's NATS and symbol table.
type Env struct {
	Bus         Bus
	Instruments Instruments
	Close       func() // nil when there is nothing to close
}

// viewWait bounds the book's answer to one td.view request.
const viewWait = 2 * time.Second

// Serve speaks C4 on rw, the worker's end of fd 3, and runs one account until Stop, the shim's EOF,
// or ctx. It closes rw when it returns. The int is the exit code (PROTOCOL §5.3).
//
// Init.payload is a tdctl.InitPayload: the api_id, its kind and its unsealed credentials. Start
// connects, recons, and checks the position mode; Done(START, ok) goes out once the account is
// READY, after a Report saying so. Live config carries nothing for TD yet: a Live is applied as is.
//
// Init and Start must come without deadline_ms, as the TD agent sends them: c4 ends their context when a deadline was
// set and they return, and the subscriptions and connections made in them live as long as it does.
func Serve(ctx context.Context, rw io.ReadWriteCloser, cfg ServeConfig) int {
	log := zerolog.Nop()
	if cfg.Log != nil {
		log = *cfg.Log
	}
	p := &plane{cfg: cfg, log: log}
	defer p.close()
	return c4.Serve(ctx, rw, c4.Config{
		Kind: "account", Contract: Contract, Contracts: Contracts(), Release: cfg.Release,
		Log: func(msg string, err error) { log.Info().Err(err).Msg(msg) },
	}, p)
}

type plane struct {
	cfg       ServeConfig
	log       zerolog.Logger
	w         *Worker
	env       *Env
	apiID     int64
	orderSubj string
	viewSubj  string
	stopView  func()
	stopOrder func()
}

func (p *plane) close() {
	if p.stopOrder != nil {
		p.stopOrder()
	}
	if p.stopView != nil {
		p.stopView()
	}
	if p.env != nil && p.env.Close != nil {
		p.env.Close()
	}
}

func (p *plane) Init(ctx context.Context, s *c4.Session, payload []byte) error {
	in := &tdctlv1.InitPayload{}
	if err := proto.Unmarshal(payload, in); err != nil {
		return errors.New("init payload")
	}
	if in.GetApiId() <= 0 || in.GetKind() == "" {
		return errors.New("api_id and kind are required")
	}
	// td.{order,view,evt}.{td_instance}.{api_id}. Empty or illegal td_instance fails closed
	// and is not guessed (E21-D042–E21-D044).
	orderSubj, err := tdsubject.Order(in.GetTdInstance(), in.GetApiId())
	if err != nil {
		return fmt.Errorf("td subject: %w", err)
	}
	viewSubj, err := tdsubject.View(in.GetTdInstance(), in.GetApiId())
	if err != nil {
		return fmt.Errorf("td subject: %w", err)
	}
	evtSubj, err := tdsubject.Evt(in.GetTdInstance(), in.GetApiId())
	if err != nil {
		return fmt.Errorf("td subject: %w", err)
	}
	if p.cfg.Kinds == nil || p.cfg.Doer == nil || p.cfg.Connect == nil {
		return errors.New("kinds, doer and connect are required")
	}
	kind, ok := p.cfg.Kinds(in.GetKind())
	if !ok || kind.Account == nil {
		return fmt.Errorf("unknown account kind %s", in.GetKind())
	}
	// A kind that trades several venues routes orders by venue, over one trade connection each;
	// Account has one NewTradeStream. Phase 1 does not run them (BinancePM, E06-D014).
	if len(kind.Trades) != 1 {
		return errors.New(ReasonKindUnsupported)
	}
	creds, err := credentials(&kind, in.GetCredentials())
	if err != nil {
		return err
	}
	if _, err := (exchange.AccountConfig{Validity: p.cfg.Validity}).Window(); err != nil {
		return err
	}
	if p.cfg.ClockSkew < 0 {
		return errors.New("clock skew must not be negative")
	}
	acct, err := kind.Account(exchange.AccountConfig{
		APIID: in.GetApiId(), Credentials: creds,
		// The hosts are the TD instance's, per account kind, carried in Init (E06-D016).
		RESTEndpoint: in.GetRestUrl(), StreamEndpoint: in.GetStreamUrl(), Simulated: in.GetSimulated(),
		Validity: p.cfg.Validity,
	})
	if err != nil || acct == nil {
		// The factory's error may quote what it could not parse.
		return fmt.Errorf("credentials: %s cannot build an account from them", kind.Name)
	}
	env, err := p.cfg.Connect(ctx, in.GetNats(), kind.Trades[0])
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	if env == nil || env.Bus == nil || env.Instruments == nil {
		return errors.New("connect: no bus or symbol table")
	}
	p.env = env
	now := p.cfg.Now
	if now == nil {
		now = time.Now
	}
	source := &commonv1.WorkerRef{Key: p.cfg.WorkerKey, Incarnation: p.cfg.Incarnation}
	bk := newBook(env.Instruments, env.Bus, evtSubj, source, p.log, now)
	skew, hold := p.cfg.ClockSkew, p.cfg.RateHold
	if skew == 0 {
		skew = time.Second
	}
	if hold == 0 {
		hold = time.Minute
	}
	win, _ := (exchange.AccountConfig{Validity: p.cfg.Validity}).Window()
	p.apiID = in.GetApiId()
	p.orderSubj = orderSubj
	p.viewSubj = viewSubj
	p.w = newWorker(p.cfg, p.log, acct, bk, func(r *tdctlv1.Report) error { return s.Report(r) })
	bk.configure(orderEnv{
		trades: kind.Trades, limits: acct.Limits(), validity: win, skew: skew, hold: hold,
		onState: p.w.noteState, report: func(r *tdctlv1.Report) error { return s.Report(r) },
	})
	go bk.run(ctx)
	// td.view answers from here on, before the first recon: the reply says how far along the
	// account is (E06-D006).
	stop, err := env.Bus.Respond(p.viewSubj, func(req []byte) []byte { return viewReply(ctx, bk, req) })
	if err != nil {
		return fmt.Errorf("td.view: %w", err)
	}
	p.stopView = stop
	p.log.Info().Int64("api_id", in.GetApiId()).Str("kind", kind.Name).Msg("init")
	return nil
}

// viewReply answers one td.view request.
func viewReply(ctx context.Context, bk *book, req []byte) []byte {
	q := &tdv1.ViewRequest{}
	var r *tdv1.ViewReply
	if err := proto.Unmarshal(req, q); err != nil {
		r = &tdv1.ViewReply{Reply: &tdv1.ViewReply_Error{Error: &commonv1.Error{Code: "invalid", Message: "view request does not parse"}}}
	} else {
		vctx, cancel := context.WithTimeout(ctx, viewWait)
		r = bk.view(vctx, q)
		cancel()
		if r == nil {
			r = &tdv1.ViewReply{Reply: &tdv1.ViewReply_Error{Error: &commonv1.Error{Code: "unavailable", Message: "the worker is stopping", Retryable: true}}}
		}
	}
	b, _ := proto.Marshal(r)
	return b
}

// credentials checks the unsealed credentials against what the kind takes. The errors never quote
// them.
func credentials(kind *exchange.AccountKind, c *tdctlv1.Credentials) (exchange.Credentials, error) {
	out := exchange.Credentials{Type: exchange.KeyType(c.GetKeyType()), Key: c.GetKey(), Secret: c.GetSecret(), Passphrase: c.GetPassphrase()}
	switch {
	case !slices.Contains(kind.KeyTypes, out.Type):
		return exchange.Credentials{}, fmt.Errorf("credentials: %s does not take key type %q", kind.Name, c.GetKeyType())
	case out.Key == "" || out.Secret == "":
		return exchange.Credentials{}, errors.New("credentials: key and secret are required")
	case kind.Passphrase && out.Passphrase == "":
		return exchange.Credentials{}, fmt.Errorf("credentials: %s needs a passphrase", kind.Name)
	}
	return out, nil
}

func (p *plane) Start(ctx context.Context, _ []byte) error {
	if err := p.w.Start(ctx); err != nil {
		return err
	}
	// td.order is served only once the account is READY (E06-D010).
	stop, err := p.env.Bus.Respond(p.orderSubj, func(req []byte) []byte { return p.w.handleOrder(ctx, req) })
	if err != nil {
		return fmt.Errorf("td.order: %w", err)
	}
	p.stopOrder = stop
	return nil
}

func (p *plane) Run(ctx context.Context) error { return p.w.Run(ctx) }

// Live: TD has no live config yet. cancel_on_disconnect_s is not acted on (E06-D025).
func (p *plane) Live([]byte) error { return nil }
