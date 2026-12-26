package md

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/c4"
	"github.com/BullionBear/mftiko/pkg/logger"
	"github.com/BullionBear/mftiko/sdk/internal/symclient"
)

// Source is what an author writes: one origin of market data.
type Source interface {
	// Accept says whether the source can serve f, from its topic and its instrument (f.Info). It is asked once, when
	// f enters the list or its exch_ticker changes. An error is final for the session: the feed is REJECTED with that
	// text. So it is for "this venue has no such topic", never for "not connected yet".
	Accept(f Feed) error
	// Run serves w.Feeds() until ctx ends. It owns the connections; Worker.Keep does the usual loop. When it returns
	// before that, the worker ends with its error, and the platform starts another.
	Run(ctx context.Context, w *Worker) error
}

// Config is a worker.
type Config struct {
	Name    string // the component in the log
	Release string // your version, shown by the platform
	// Open builds the Source, once, before anything is subscribed. Its error ends the worker and is shown to the
	// trader, so it must not quote a credential.
	Open func(ctx context.Context, in Init) (Source, error)
	Tape TapeLimits
	Log  *zerolog.Logger // nil is one JSON object a line on stderr (PROTOCOL §9.1)
}

// Init is what a session declared for this source.
type Init struct {
	Instance    string
	Params      []byte       // sources[].params, a JSON object; nil when there is none
	Credentials *Credentials // the account sources[].api_id names; nil when it names none
	Log         zerolog.Logger
}

// Credentials are the venue credentials of one account. They print as a placeholder: they must not reach a log.
type Credentials struct {
	KeyType                 string // hmac or ed25519
	Key, Secret, Passphrase string
}

// String hides the credentials.
func (Credentials) String() string { return "md.Credentials(hidden)" }

// GoString hides the credentials.
func (c Credentials) GoString() string { return c.String() }

// Main runs a worker under mftiko and returns its exit code: func main() { os.Exit(md.Main(cfg)) }. It takes the
// control connection and the NATS address from the environment (PROTOCOL §5.4), and SIGTERM as a Stop.
func Main(cfg Config) int {
	fd := 3
	if v := os.Getenv("MFTIKO_CTL_FD"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			fmt.Fprintf(os.Stderr, "MFTIKO_CTL_FD %q\n", v)
			return c4.ExitOther
		}
		fd = n
	}
	ctl := os.NewFile(uintptr(fd), "ctl")
	if ctl == nil {
		fmt.Fprintf(os.Stderr, "no control connection on fd %d: this program is started by mftiko, or by mftiko-conformance\n", fd)
		return c4.ExitOther
	}
	syscall.CloseOnExec(fd)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	return Serve(ctx, ctl, os.Getenv("MFTIKO_NATS_URL"), cfg)
}

// Serve is Main with the control connection and the NATS address given.
func Serve(ctx context.Context, ctl io.ReadWriteCloser, natsURL string, cfg Config) int {
	log := logger.New(cmp.Or(cfg.Name, "md-worker"), cfg.Release, "")
	if cfg.Log != nil {
		log = *cfg.Log
	}
	p := &plane{cfg: cfg, url: natsURL, log: log}
	defer p.close()
	return c4.Serve(ctx, ctl, c4.Config{
		Kind: "conn", Contract: Contract, Contracts: Contracts(), Release: cfg.Release,
		Log: func(msg string, err error) { log.Info().Err(err).Msg(msg) },
	}, p)
}

// plane is one C4 session.
type plane struct {
	cfg Config
	url string
	log zerolog.Logger
	nc  *nats.Conn
	w   *Worker
}

func (s *plane) close() {
	if s.nc != nil {
		s.nc.Close()
	}
}

func (s *plane) Init(ctx context.Context, sess *c4.Session, payload []byte) error {
	in := &mdctlv1.InitPayload{}
	if err := proto.Unmarshal(payload, in); err != nil {
		return errors.New("init payload")
	}
	switch {
	case s.cfg.Open == nil:
		return errors.New("md: Config.Open is not set")
	case s.url == "":
		return errors.New("MFTIKO_NATS_URL is empty")
	case in.GetFeedPrefix() == "" || in.GetViewPrefix() == "" || in.GetNats() == nil:
		return errors.New("init: feed_prefix, view_prefix and nats are required")
	}
	bus := NewBus(true)
	nc, err := s.dial(in.GetNats(), bus)
	if err != nil {
		return errors.New("nats: cannot connect") // the client's text can quote the credentials
	}
	s.nc = nc
	open := Init{Instance: in.GetMdInstance(), Params: in.GetParams(), Log: s.log}
	if c := in.GetCredentials(); c != nil {
		open.Credentials = &Credentials{KeyType: c.GetKeyType(), Key: c.GetKey(), Secret: c.GetSecret(), Passphrase: c.GetPassphrase()}
	}
	src, err := s.cfg.Open(ctx, open)
	if err != nil {
		return err
	}
	if src == nil {
		return errors.New("md: Config.Open returned no Source")
	}
	s.w = newWorker(src, symclient.NATS(nc), s.log)
	s.w.pub = NewPublisher(PublisherConfig{
		FeedPrefix: in.GetFeedPrefix(), ViewPrefix: in.GetViewPrefix(), Epoch: in.GetConnEpoch(),
		Publish: nc.Publish, Bus: bus, Tape: s.cfg.Tape, Log: &s.log,
		Report: func(r *mdctlv1.Report) error { return sess.Report(r) },
		Subscribe: func(subject string, handler func(string, []byte)) (func(), error) {
			sub, err := nc.Subscribe(subject, func(m *nats.Msg) { handler(m.Reply, m.Data) })
			if err != nil {
				return nil, err
			}
			return func() { sub.Unsubscribe() }, nc.FlushTimeout(5 * time.Second) //nolint:errcheck // gone with the connection
		},
	})
	return nil
}

func (s *plane) dial(c *mdctlv1.NatsCredentials, bus *Bus) (*nats.Conn, error) {
	return nats.Connect(s.url,
		nats.Name("mftiko-md-worker"), nats.MaxReconnects(-1),
		nats.UserJWTAndSeed(c.GetUserJwt(), c.GetSeed()), nats.CustomInboxPrefix(c.GetInboxPrefix()),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { s.log.Warn().Msg("nats disconnected"); bus.Set(false) }),
		nats.ReconnectHandler(func(*nats.Conn) { s.log.Info().Msg("nats reconnected"); bus.Set(true) }),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			e := s.log.Error().Err(err)
			if sub != nil {
				e = e.Str("subject", sub.Subject)
			}
			e.Msg("nats")
		}),
	)
}

func (s *plane) Start(context.Context, []byte) error { return nil }

func (s *plane) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go s.w.pub.WatchBus(ctx)
	go s.w.follow(ctx)
	err := s.w.src.Run(ctx, s.w)
	s.w.pub.Close()
	s.nc.FlushTimeout(time.Second) //nolint:errcheck // the worker is ending
	if err == nil && ctx.Err() == nil {
		err = errors.New("md: Source.Run returned")
	}
	return err
}

func (s *plane) Live(payload []byte) error {
	d := &mdctlv1.Desired{}
	if err := proto.Unmarshal(payload, d); err != nil {
		return err
	}
	s.w.want(d)
	return nil
}

// ---------- Worker ----------

const (
	symSubject    = "sym"
	symChanged    = "sym.v1.changed."
	symCheckEvery = 30 * time.Second // a lost notice is found here
	symRetry      = time.Second
)

// Worker is what a Source works with: the feeds to serve, and the connections it publishes them on.
type Worker struct {
	src Source
	sym symclient.Bus
	pub *Publisher
	log zerolog.Logger

	kick    chan struct{} // look at the list and SYM again
	changed chan struct{}

	mu    sync.Mutex
	ver   *commonv1.Version
	names []string // what the agent asked for
	rows  map[string]*row
	feeds map[string]*entry
}

// row is SYM's last answer for one ticker.
type row struct {
	info  *symbol.Info // nil: not listed
	known bool         // SYM has answered
	fresh bool
}

// entry is a feed the Source was asked about.
type entry struct {
	feed    Feed
	refused string // why it will never be served
	link    *Link  // where it is subscribed
	waiting bool   // its instrument is not tradable now
}

func newWorker(src Source, sym symclient.Bus, log zerolog.Logger) *Worker {
	return &Worker{
		src: src, sym: sym, log: log, kick: make(chan struct{}, 1), changed: make(chan struct{}, 1),
		rows: map[string]*row{}, feeds: map[string]*entry{},
	}
}

// Log is the worker's log. Do not write a credential to it.
func (w *Worker) Log() *zerolog.Logger { return &w.log }

// Feeds are the feeds to serve now, sorted by Key: on the list, accepted, and tradable. Feed.Info has the row to
// subscribe with.
func (w *Worker) Feeds() []Feed {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []Feed
	for _, e := range w.feeds {
		if e.refused == "" && !e.waiting {
			out = append(out, e.feed)
		}
	}
	slices.SortFunc(out, func(a, b Feed) int { return strings.Compare(a.Key(), b.Key()) })
	return out
}

// Changed receives after Feeds has changed. One pending value stands for any number of changes, and there is one
// channel for the worker.
func (w *Worker) Changed() <-chan struct{} { return w.changed }

// Dial takes and reports the next conn_epoch; see Publisher.Dial. Most sources use Keep instead.
func (w *Worker) Dial() (*Link, error) {
	l, err := w.pub.Dial()
	if err != nil {
		return nil, err
	}
	l.w = w
	return l, nil
}

// Keep runs connect until ctx ends, one call for each connection. connect dials the venue, calls l.Up when the
// connection is there, serves the feeds, and returns when it is gone. After a connection that came up the next dial
// is immediate; after one that did not, Keep waits 1 s, then twice as long each time, up to 30 s.
func (w *Worker) Keep(ctx context.Context, connect func(ctx context.Context, l *Link) error) error {
	var wait time.Duration
	for {
		if err := sleep(ctx, wait); err != nil {
			return nil
		}
		l, err := w.Dial()
		if err != nil {
			return err
		}
		err = connect(ctx, l)
		l.Down()
		if ctx.Err() != nil {
			return nil
		}
		wait = Backoff(wait, l.cameUp(), 0, 0)
		w.log.Warn().Err(err).Uint64("conn_epoch", l.epoch).Dur("retry_in", wait).Msg("connection ended")
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Subscribed says that the venue has accepted the subscription of these feeds on l. That makes them SUBSCRIBED, and
// lets a session that waits for them start. When l goes down they are PENDING again.
func (l *Link) Subscribed(feeds ...Feed) {
	if l.w == nil {
		return
	}
	l.w.edit(func() {
		for _, f := range feeds {
			if e := l.w.feeds[f.Key()]; e != nil && e.link == nil {
				e.link = l
			}
		}
	})
}

// Refuse says that the venue will never serve f, and why. The sessions that asked for it end.
func (l *Link) Refuse(f Feed, reason string) {
	if l.w == nil {
		return
	}
	l.w.edit(func() {
		if e := l.w.feeds[f.Key()]; e != nil {
			e.refused, e.link = cmp.Or(reason, "refused"), nil
		}
	})
}

// moved is Take, on the Worker's side.
func (w *Worker) moved(l *Link, feeds []Feed) {
	w.edit(func() {
		for _, f := range feeds {
			if e := w.feeds[f.Key()]; e != nil {
				e.link = l
			}
		}
	})
}

func (w *Worker) lost(l *Link) {
	w.edit(func() {
		for _, e := range w.feeds {
			if e.link == l {
				e.link = nil
			}
		}
	})
}

// edit changes the feeds' states and reports them.
func (w *Worker) edit(f func()) {
	w.mu.Lock()
	f()
	w.pushLocked()
	w.mu.Unlock()
	w.pub.Flush()
}

// pushLocked gives the Publisher the state of every name on the list.
func (w *Worker) pushLocked() {
	list := make([]Status, 0, len(w.names))
	for _, name := range w.names {
		list = append(list, w.statusOf(name))
	}
	w.pub.SetFeeds(list)
}

func (w *Worker) statusOf(name string) Status {
	const rejected, pending = mdctlv1.FeedState_FEED_STATE_REJECTED, mdctlv1.FeedState_FEED_STATE_PENDING
	topic, ticker, ok := strings.Cut(name, ".")
	if !ok || topic == "" || ticker == "" {
		return Status{Feed: Feed{Topic: name}, State: rejected, Reason: "bad feed"}
	}
	s := Status{Feed: Feed{Topic: topic, Ticker: ticker}, State: pending}
	r, e := w.rows[ticker], w.feeds[name]
	switch {
	case r == nil || !r.known:
		s.Reason = "sym has not answered"
		return s
	case r.info == nil:
		s.State, s.Reason = rejected, "not listed"
		return s
	case e == nil:
		s.Reason = "new"
		return s
	case e.refused != "":
		s.State, s.Reason = rejected, e.refused
		return s
	case e.waiting:
		s.Reason = cmp.Or(string(r.info.Status), "not tradable")
		return s
	}
	s.Feed, s.Open = e.feed, true
	if e.link == nil {
		s.Reason = "not subscribed yet"
		return s
	}
	s.State = mdctlv1.FeedState_FEED_STATE_SUBSCRIBED
	return s
}

// want takes the agent's list. An older one is ignored. It does not ask SYM: the caller is reading fd 3.
func (w *Worker) want(d *mdctlv1.Desired) {
	var names []string
	for _, a := range d.GetAtoms() {
		names = append(names, a.GetFeeds()...)
	}
	slices.Sort(names)
	names = slices.Compact(names)
	w.mu.Lock()
	if w.ver != nil && !newer(w.ver, d.GetVersion()) {
		w.mu.Unlock()
		return
	}
	w.ver = &commonv1.Version{Epoch: d.GetVersion().GetEpoch(), Seq: d.GetVersion().GetSeq()}
	w.names = names
	gone := false
	for name := range w.feeds {
		if _, ok := slices.BinarySearch(names, name); !ok {
			delete(w.feeds, name)
			gone = true
		}
	}
	w.pushLocked()
	w.mu.Unlock()
	w.pub.Flush()
	if gone {
		signalOne(w.changed)
	}
	signalOne(w.kick)
}

func newer(old, next *commonv1.Version) bool {
	if next.GetEpoch() != old.GetEpoch() {
		return next.GetEpoch() > old.GetEpoch()
	}
	return next.GetSeq() > old.GetSeq()
}

func signalOne(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// follow keeps the rows of the listed tickers as SYM has them, and asks the Source about each new feed.
func (w *Worker) follow(ctx context.Context) {
	watching := false
	check := time.NewTicker(symCheckEvery)
	defer check.Stop()
	for {
		if !watching {
			err := w.sym.Subscribe(ctx, symChanged+">", func(subject string, _ []byte) {
				w.stale(strings.TrimPrefix(subject, symChanged))
			})
			if watching = err == nil; err != nil && ctx.Err() == nil {
				w.log.Warn().Err(err).Msg("sym notices")
			}
		}
		var retry <-chan time.Time
		if !w.resolve(ctx) {
			retry = time.After(symRetry)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.kick:
		case <-retry:
		case <-check.C:
			w.stale("")
		}
	}
}

// stale has the rows of one table, {venue}.{category}, asked for again; "" is all of them.
func (w *Worker) stale(table string) {
	venue, category, _ := strings.Cut(table, ".")
	w.mu.Lock()
	for ticker, r := range w.rows {
		if table == "" || strings.HasPrefix(ticker, venue+"_"+category+"_") {
			r.fresh = false
		}
	}
	w.mu.Unlock()
	signalOne(w.kick)
}

// resolve reports whether SYM answered everything that was asked. It runs on one goroutine.
func (w *Worker) resolve(ctx context.Context) bool {
	w.mu.Lock()
	need, listed := []string{}, map[string]bool{}
	for _, name := range w.names {
		_, ticker, ok := strings.Cut(name, ".")
		if !ok || ticker == "" || listed[ticker] {
			continue
		}
		listed[ticker] = true
		if r := w.rows[ticker]; r == nil || !r.fresh {
			need = append(need, ticker)
		}
	}
	for ticker := range w.rows {
		if !listed[ticker] {
			delete(w.rows, ticker)
		}
	}
	w.mu.Unlock()

	complete := true
	for _, ticker := range need {
		// Fresh before the question: a change during it asks again.
		w.mu.Lock()
		r := w.rows[ticker]
		if r == nil {
			r = &row{}
			w.rows[ticker] = r
		}
		r.fresh = true
		w.mu.Unlock()
		info, err := w.ask(ctx, ticker)
		w.mu.Lock()
		switch {
		case err == nil:
			r.info, r.known = info, true
		case errors.Is(err, symbol.ErrNotFound):
			r.info, r.known = nil, true
		default: // the last answer stands
			r.fresh, complete = false, false
			w.log.Warn().Err(err).Str("ticker", ticker).Msg("sym")
		}
		w.mu.Unlock()
		if ctx.Err() != nil {
			return true
		}
	}
	w.admit()
	return complete
}

func (w *Worker) ask(ctx context.Context, ticker string) (*symbol.Info, error) {
	if _, err := symbol.Parse(ticker); err != nil {
		return nil, symbol.ErrNotFound
	}
	rep := &symv1.Reply{}
	req := &symv1.Request{Req: &symv1.Request_Get{Get: &symv1.GetRequest{UniversalTicker: ticker}}}
	if err := w.sym.Request(ctx, symSubject, req, rep); err != nil {
		return nil, err
	}
	info, err := symclient.InfoFromProto(rep.GetInfo())
	if err != nil {
		return nil, err
	}
	return &info, nil
}

// admit asks the Source about the feeds it has not seen, and applies what SYM now says to the others.
func (w *Worker) admit() {
	w.mu.Lock()
	var ask []Feed
	for _, name := range w.names {
		topic, ticker, ok := strings.Cut(name, ".")
		r, e := w.rows[ticker], w.feeds[name]
		if !ok || topic == "" || r == nil || r.info == nil || !r.info.IsTradable() {
			continue
		}
		if e == nil || (e.feed.Info != nil && e.feed.Info.ExchTicker != r.info.ExchTicker) {
			ask = append(ask, Feed{Topic: topic, Ticker: ticker, UID: r.info.UID, Info: r.info})
		}
	}
	w.mu.Unlock()
	verdict := map[string]error{}
	for _, f := range ask { // the Source's code: not under the lock
		verdict[f.Key()] = w.src.Accept(f)
	}

	w.mu.Lock()
	changed, again := false, false
	for _, name := range w.names {
		topic, ticker, _ := strings.Cut(name, ".")
		r, e := w.rows[ticker], w.feeds[name]
		if r == nil || !r.known {
			continue
		}
		if r.info == nil {
			if e != nil {
				delete(w.feeds, name)
				changed = true
			}
			continue
		}
		f := Feed{Topic: topic, Ticker: ticker, UID: r.info.UID, Info: r.info}
		err, asked := verdict[name]
		switch {
		case !r.info.IsTradable():
			if e != nil && !e.waiting {
				e.waiting, e.link, changed = true, nil, true
			}
			continue
		case asked:
			e = &entry{feed: f}
			if err != nil {
				e.refused = cmp.Or(err.Error(), "refused")
			}
			w.feeds[name], changed = e, true
		case e == nil:
			again = true // it came onto the list just now
			continue
		}
		if e.waiting {
			e.waiting, changed = false, true
		}
		if e.feed.Info != r.info {
			changed = changed || e.feed.UID != f.UID
			e.feed = f
		}
	}
	w.pushLocked()
	w.mu.Unlock()
	w.pub.Flush()
	if changed {
		signalOne(w.changed)
	}
	if again {
		signalOne(w.kick)
	}
}
