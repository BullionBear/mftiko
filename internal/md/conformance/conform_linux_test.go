package conformance

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/wire/envelope"
	"github.com/BullionBear/mftiko/contract/wire/frame"
	"github.com/BullionBear/mftiko/internal/platform/conform"
	"github.com/BullionBear/mftiko/internal/sts"
)

const envWorker = "MFTIKO_TEST_MD_WORKER"

func TestMain(m *testing.M) {
	if os.Getenv(envWorker) == "1" {
		(&worker{feeds: map[string]*wfeed{}}).run()
		return
	}
	os.Exit(m.Run())
}

// A worker that keeps the contract passes every check, and one that breaks a rule fails the check of that rule and,
// the ending aside, nothing before it. The worker takes its fault from params.
func TestFaults(t *testing.T) {
	for _, tc := range []struct{ fault, check, detail string }{
		{"", "", ""},
		{"kind", CheckControl, "Hello.kind"},
		{"contracts", CheckControl, "no md.v1"},
		{"no_applied", CheckFeeds, "no Applied"},
		{"unknown_topic", CheckFeeds, "want REJECTED"},
		{"no_reason", CheckFeeds, "without a reason"},
		{"same_epoch", CheckFeeds, "conn_epoch 41"},
		{"seq_gap", CheckEnvelope, "seq "},
		{"digest", CheckEnvelope, "digest"},
		{"late_epoch", CheckEnvelope, "last Report"},
		{"stale_ts", CheckEnvelope, "md_ts_ns"},
		{"uid", CheckEvents, "uid 0"},
		{"kind_of_event", CheckEvents, "carries"},
		{"nan", CheckEvents, "not a number"},
		{"no_reset", CheckBook, "not a reset"},
		{"lost_delta", CheckSnapshot, "the increments give"},
		{"tape_order", CheckTape, "newest first"},
		{"tape_event", CheckTape, "not the one"},
		{"tape_limit", CheckTape, "limit 5001"},
		{"other_view", CheckView, "want unsupported"},
		{"reject_halted", CheckHalt, "want PENDING"},
		{"old_uid", CheckRelist, "old uid"},
		{"old_view_uid", CheckRelist, "md.view"},
		{"keep_removed", CheckResub, "after it left the list"},
		{"no_gap", CheckReconnect, "continuous_since_ns"},
		{"gap_missing", CheckReconnect, "without a gap"},
		{"beat", CheckBeat, "without a Beat"},
		{"outside", CheckNATS, "Publish Violation"},
		{"leak", CheckSecrets, "credential"},
		{"leak_stdout", CheckSecrets, "credential"},
		{"leak_key", CheckSecrets, "credential"},
		{"exit_code", CheckStop, "exit code 3"},
		{"no_stopped", CheckStop, "no Stopped"},
		{"sigterm", CheckSignal, "still running"},
		{"eof", CheckEOF, "still running"},
		{"bad_init", CheckBadInit, "Done(INIT, false)"},
	} {
		t.Run(firstOf(tc.fault, "none"), func(t *testing.T) {
			t.Parallel()
			params, err := json.Marshal(map[string]any{"fault": tc.fault, "venue": map[string]string{"api_key": "the-venue-key"}})
			if err != nil {
				t.Fatal(err)
			}
			rep, err := Run(context.Background(), Config{
				Command: []string{os.Args[0]}, Env: []string{envWorker + "=1", "FAULT=" + tc.fault}, Params: params,
				Feeds:   []string{"trade.Binance_Spot_BTCUSDT", "orderbook_delta.Binance_Spot_BTCUSDT", "bestquote.Binance_Spot_BTCUSDT"},
				Wait:    5 * time.Second,
				Disrupt: func(_ context.Context, pid int) error { return syscall.Kill(pid, syscall.SIGUSR1) },
			})
			if err != nil {
				t.Fatal(err)
			}
			var failed []conform.Check
			for _, c := range rep.Checks {
				if c.Status == conform.Fail {
					failed = append(failed, c)
				}
			}
			switch {
			case tc.check == "" && len(failed) > 0:
				t.Fatalf("\n%s", rep.Table())
			case tc.check == "":
			case len(failed) == 0:
				t.Fatalf("nothing failed\n%s", rep.Table())
			default:
				for _, c := range failed {
					if c.ID == tc.check && strings.Contains(c.Detail, tc.detail) {
						return
					}
				}
				t.Fatalf("want %s to fail with %q\n%s", tc.check, tc.detail, rep.Table())
			}
		})
	}
}

// The suite reads as a strategy would: its subjects are among those the platform gives a session with these feeds
// (E24-D004). The suite does not import the STS plane, so they are written in both places.
func TestSubjectsAreASessions(t *testing.T) {
	for _, builtIn := range []bool{false, true} {
		s := &suite{cfg: Config{Feeds: DefaultFeeds}, root: instance + "." + sourceID}
		spec := &sessionv1.SessionSpec{Sources: []*sessionv1.SourceDecl{{Name: "worker", Id: sourceID}}}
		source := "worker"
		if builtIn {
			s.root, spec.Sources, source = instance, nil, ""
		}
		for _, f := range DefaultFeeds {
			spec.Feeds = append(spec.Feeds, &sessionv1.FeedDecl{Feed: f, MdInstance: instance, Source: source})
		}
		perms, err := sts.SessionPermissions(sessionID, spec, func(string) string { return instance })
		if err != nil {
			t.Fatal(err)
		}
		pubs, subs := s.subjects()
		for _, p := range pubs {
			if !slices.Contains(perms.Pub, p) {
				t.Errorf("a session may not publish to %s", p)
			}
		}
		for _, p := range subs {
			if !slices.Contains(perms.Sub, p) {
				t.Errorf("a session may not subscribe to %s", p)
			}
		}
	}
}

// The Go example is written with sdk/md, and nothing else of mftiko.
func TestGoExample(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "md-go")
	cmd := exec.Command("go", "build", "-o", bin, "./examples/md/go")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	keeps(t, Config{Command: []string{bin}, Params: []byte(`{"interval_ms":10}`)})
}

// keeps runs every check, the reconnect with SIGUSR1.
func keeps(t *testing.T, cfg Config) {
	t.Helper()
	cfg.Disrupt = func(_ context.Context, pid int) error { return syscall.Kill(pid, syscall.SIGUSR1) }
	rep, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rep.Checks {
		if c.Status != conform.Pass {
			t.Fatalf("\n%s", rep.Table())
		}
	}
}

// The Python example keeps the contract without any of mftiko's code. MFTIKO_PYTHON names an interpreter that has the
// packages of examples/md/python/requirements-dev.txt; CI sets it.
func TestPythonExample(t *testing.T) {
	python := os.Getenv("MFTIKO_PYTHON")
	if python == "" && os.Getenv("MFTIKO_REQUIRE_PYTHON") == "1" {
		t.Fatal("MFTIKO_PYTHON is not set")
	}
	if python == "" {
		t.Skip("MFTIKO_PYTHON is not set")
	}
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	gen := t.TempDir()
	protos := filepath.Join(root, "contract/proto")
	var files []string
	for _, p := range []string{"common", "worker", "mdctl", "md", "sym"} {
		m, err := filepath.Glob(filepath.Join(protos, "mftiko", p, "v1", "*.proto"))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	cmd := exec.Command(python, append([]string{"-m", "grpc_tools.protoc", "-I", protos, "--python_out", gen}, files...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("protoc: %v\n%s", err, out)
	}
	keeps(t, Config{
		Command: []string{python, filepath.Join(root, "examples/md/python/worker.py")},
		Env:     []string{"PYTHONPATH=" + gen, "HOME=" + t.TempDir()},
	})
}

// ---------- the worker under test: a synthetic venue, and one fault ----------

type wfeed struct {
	topic, ticker string
	uid, first    uint32
	state         mdctlv1.FeedState
	reason        string
	seq           uint64
	reset         bool
	view          *nats.Subscription
}

type worker struct {
	mu     sync.Mutex
	out    *frame.Writer
	nc     *nats.Conn
	fault  string
	epoch  uint64
	fp, vp string
	feeds  map[string]*wfeed
	order  []string
	tape   []*mdv1.TapeEvent
	gaps   []*mdv1.Gap
	since  int64
	bids   map[float64]float64
	n      int
	up     bool
}

func (w *worker) send(m *workerv1.WorkerUp) { w.out.Write(m) } //nolint:errcheck // the harness is gone

func (w *worker) run() {
	ctl := os.NewFile(3, "ctl")
	w.out, w.fault = frame.NewWriter(ctl), os.Getenv("FAULT")
	hello := &workerv1.Hello{Kind: "conn", Contracts: []string{"worker.v1", contract, "md.v1"}, Pid: int32(os.Getpid())}
	switch w.fault {
	case "kind":
		hello.Kind = "worker"
	case "contracts":
		hello.Contracts = hello.Contracts[:2]
	}
	w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Hello{Hello: hello}})
	go func() {
		for n := uint64(1); ; n++ {
			time.Sleep(time.Second)
			if w.fault == "beat" && n > 1 {
				time.Sleep(4 * time.Second)
			}
			w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Beat{Beat: &workerv1.Beat{Seq: n}}})
		}
	}()
	term, usr := make(chan os.Signal, 1), make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	signal.Notify(usr, syscall.SIGUSR1)
	go func() {
		for range usr {
			w.dial(true)
		}
	}()
	go func() {
		for range term {
			if w.fault != "sigterm" {
				w.finish(commonv1.Outcome_OUTCOME_DONE, true, 0)
			}
		}
	}()
	rd := frame.NewReader(bufio.NewReader(ctl))
	for {
		m := &workerv1.WorkerDown{}
		if err := rd.Read(m); err != nil {
			if w.fault == "eof" {
				select {}
			}
			os.Exit(0)
		}
		switch msg := m.Msg.(type) {
		case *workerv1.WorkerDown_Init:
			p := &mdctlv1.InitPayload{}
			err := proto.Unmarshal(msg.Init.GetPayload(), p)
			if err == nil {
				err = w.init(p)
			}
			if err != nil && w.fault != "bad_init" {
				w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Done{Done: &workerv1.Done{Verb: workerv1.Verb_VERB_INIT, Error: "payload"}}})
				w.finish(commonv1.Outcome_OUTCOME_INIT_FAILED, false, 10)
			}
			w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Done{Done: &workerv1.Done{Verb: workerv1.Verb_VERB_INIT, Ok: true}}})
		case *workerv1.WorkerDown_Start:
			w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Done{Done: &workerv1.Done{Verb: workerv1.Verb_VERB_START, Ok: true}}})
			w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Stage{Stage: &workerv1.Stage{Name: "running"}}})
			w.dial(false)
			go w.publish()
		case *workerv1.WorkerDown_Live:
			d := &mdctlv1.Desired{}
			if proto.Unmarshal(msg.Live.GetPayload(), d) == nil && len(d.GetAtoms()) == 1 {
				w.desired(d.GetAtoms()[0].GetFeeds())
			}
			if w.fault != "no_applied" {
				w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Applied{Applied: &workerv1.Applied{Digest: msg.Live.GetDigest()}}})
			}
		case *workerv1.WorkerDown_Stop:
			w.finish(commonv1.Outcome_OUTCOME_DONE, true, 0)
		}
	}
}

func (w *worker) finish(o commonv1.Outcome, completed bool, code int) {
	w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Exiting{Exiting: &workerv1.Exiting{Outcome: o}}})
	if w.fault != "no_stopped" {
		w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Stopped{Stopped: &workerv1.Stopped{OnStopCompleted: completed}}})
	}
	if w.fault == "exit_code" {
		code = 3
	}
	os.Exit(code)
}

func (w *worker) init(p *mdctlv1.InitPayload) error {
	w.epoch, w.fp, w.vp = p.GetConnEpoch(), p.GetFeedPrefix(), p.GetViewPrefix()
	switch w.fault {
	case "leak":
		fmt.Fprintln(os.Stderr, "connecting with", p.GetNats().GetSeed())
	case "leak_stdout":
		fmt.Println("connecting with", p.GetNats().GetSeed())
	case "leak_key":
		fmt.Fprintln(os.Stderr, "params", string(p.GetParams()))
	}
	var err error
	w.nc, err = nats.Connect(os.Getenv("MFTIKO_NATS_URL"), nats.UserJWTAndSeed(p.GetNats().GetUserJwt(), p.GetNats().GetSeed()),
		nats.CustomInboxPrefix(p.GetNats().GetInboxPrefix()), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
	if err != nil {
		return err
	}
	_, err = w.nc.Subscribe("sym.v1.changed.>", func(*nats.Msg) { w.refresh() })
	return err
}

func (w *worker) dial(again bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fault != "same_epoch" || again {
		w.epoch++
	}
	w.report()
	if again {
		w.since = time.Now().UnixNano()
		w.gaps = append(w.gaps, &mdv1.Gap{StartNs: w.since - 1, EndNs: w.since})
	}
	for _, f := range w.feeds {
		f.seq, f.reset = 0, true
	}
	w.up = true
	if w.fault == "outside" {
		w.nc.Publish("md.v1.f."+instance+".trade.Binance_Spot_BTCUSDT", []byte("x")) //nolint:errcheck // refused later
	}
}

func (w *worker) report() {
	r := &mdctlv1.Report{ConnEpoch: w.epoch, State: mdctlv1.ConnState_CONN_STATE_LIVE}
	if w.fault == "late_epoch" { // the second connection is never reported
		r.ConnEpoch = min(r.ConnEpoch, lastEpoch+1)
	}
	for _, name := range w.order {
		f := w.feeds[name]
		r.Feeds = append(r.Feeds, &mdctlv1.FeedStatus{Feed: name, State: f.state, Reason: f.reason})
	}
	b, err := proto.Marshal(r)
	if err == nil {
		w.send(&workerv1.WorkerUp{Msg: &workerv1.WorkerUp_Report{Report: &workerv1.Report{Contract: contract, Payload: b}}})
	}
}

func (w *worker) desired(names []string) {
	w.mu.Lock()
	keep := map[string]bool{}
	for _, n := range names {
		keep[n] = true
		if w.feeds[n] == nil {
			topic, ticker, _ := strings.Cut(n, ".")
			w.feeds[n] = &wfeed{topic: topic, ticker: ticker, reset: true}
		}
	}
	for n, f := range w.feeds {
		if !keep[n] && w.fault != "keep_removed" {
			if f.view != nil {
				f.view.Unsubscribe() //nolint:errcheck // gone with the connection
				f.view = nil
			}
			f.state = 0 // a feed that comes back goes on counting: the connection is the same one
		}
	}
	w.order = names
	w.mu.Unlock()
	w.refresh()
}

func (w *worker) refresh() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, name := range w.order {
		f := w.feeds[name]
		switch f.topic {
		case "trade", "orderbook_delta", "bestquote":
		default:
			f.state, f.reason = mdctlv1.FeedState_FEED_STATE_REJECTED, "unsupported"
			switch w.fault {
			case "unknown_topic":
				f.state = mdctlv1.FeedState_FEED_STATE_PENDING
			case "no_reason":
				f.reason = ""
			}
			continue
		}
		q, _ := proto.Marshal(&symv1.Request{Req: &symv1.Request_Get{Get: &symv1.GetRequest{UniversalTicker: f.ticker}}})
		m, err := w.nc.Request("sym", q, 3*time.Second)
		rep := &symv1.Reply{}
		if err != nil || proto.Unmarshal(m.Data, rep) != nil {
			continue
		}
		if f.uid == 0 || w.fault != "old_uid" {
			f.uid = rep.GetInfo().GetUid()
		}
		if f.first == 0 {
			f.first = f.uid
		}
		if s := rep.GetInfo().GetStatus(); s != symv1.SymbolStatus_SYMBOL_STATUS_TRADABLE {
			f.state, f.reason = mdctlv1.FeedState_FEED_STATE_PENDING, s.String()
			if w.fault == "reject_halted" {
				f.state = mdctlv1.FeedState_FEED_STATE_REJECTED
			}
			continue
		}
		f.state, f.reason = mdctlv1.FeedState_FEED_STATE_SUBSCRIBED, ""
		if f.view == nil {
			f.view, _ = w.nc.Subscribe(w.vp+"."+name, func(m *nats.Msg) { w.view(f, m) })
		}
	}
	w.report()
}

func (w *worker) publish() {
	for range time.Tick(10 * time.Millisecond) {
		w.mu.Lock()
		w.n++
		for name, f := range w.feeds {
			if !w.up || f.state != mdctlv1.FeedState_FEED_STATE_SUBSCRIBED {
				continue
			}
			ev := &mdv1.FeedEvent{Uid: f.uid}
			meta := &mdv1.Meta{ExchTsNs: time.Now().UnixNano()}
			switch f.topic {
			case "trade":
				ev.Event = &mdv1.FeedEvent_Trade{Trade: &mdv1.Trade{Meta: meta, TradeId: fmt.Sprint(w.n), Price: 100, Qty: 1}}
			case "bestquote":
				ev.Event = &mdv1.FeedEvent_BestQuote{BestQuote: &mdv1.BestQuote{Meta: meta, Bid: 99.99, BidQty: 1, Ask: 100.01, AskQty: 1}}
				if w.fault == "nan" {
					ev.GetBestQuote().AskQty = math.NaN()
				}
				if w.fault == "kind_of_event" {
					ev.Event = &mdv1.FeedEvent_Ticker{Ticker: &mdv1.Ticker{Meta: meta}}
				}
			case "orderbook_delta":
				d := &mdv1.OrderBookDelta{Meta: meta}
				if f.reset {
					f.reset = false
					w.bids = map[float64]float64{99.99: 1, 99.98: 2}
					d.Reset_ = w.fault != "no_reset"
					d.Bids = []*mdv1.Level{{Price: 99.99, Qty: 1}, {Price: 99.98, Qty: 2}}
					d.Asks = []*mdv1.Level{{Price: 100.01, Qty: 1}}
				} else {
					q := float64(w.n%5 + 1)
					w.bids[99.99] = q
					d.Bids = []*mdv1.Level{{Price: 99.99, Qty: q}}
					if w.fault == "lost_delta" {
						d.Bids = nil
					}
				}
				ev.Event = &mdv1.FeedEvent_OrderBookDelta{OrderBookDelta: d}
			}
			if w.fault == "uid" && f.topic == "trade" {
				ev.Uid = 0
			}
			w.emit(name, f, ev)
		}
		w.mu.Unlock()
	}
}

func (w *worker) emit(name string, f *wfeed, ev *mdv1.FeedEvent) {
	f.seq++
	if w.fault == "seq_gap" && f.seq == 5 {
		f.seq++
	}
	now := time.Now().UnixNano()
	if w.fault == "stale_ts" {
		now -= int64(time.Minute)
	}
	if f.topic == "trade" {
		w.tape = append(w.tape, &mdv1.TapeEvent{ConnEpoch: w.epoch, Seq: f.seq, MdTsNs: now, Event: ev})
	}
	payload, err := proto.Marshal(ev)
	if err != nil {
		return
	}
	b := envelope.Append(nil, now, w.epoch, f.seq, payload)
	if w.fault == "digest" {
		b[envelope.OffDigest] ^= 1
	}
	w.nc.Publish(w.fp+"."+name, b) //nolint:errcheck // a lost connection shows as silence
}

func (w *worker) view(f *wfeed, m *nats.Msg) {
	w.mu.Lock()
	defer w.mu.Unlock()
	q, rep := &mdv1.ViewRequest{}, &mdv1.ViewReply{Error: "unsupported"}
	switch {
	case proto.Unmarshal(m.Data, q) != nil:
		rep.Error = "invalid"
	case f.topic == "bestquote" && w.fault == "other_view":
		rep.Error = "not_held"
	case f.topic == "orderbook_delta" && f.reset:
		rep.Error = "not_synced"
	case f.topic == "orderbook_delta":
		b := &mdv1.BookSnapshot{ConnEpoch: w.epoch, Seq: f.seq, Uid: f.uid, Asks: []*mdv1.Level{{Price: 100.01, Qty: 1}}}
		if w.fault == "old_view_uid" {
			b.Uid = f.first
		}
		for _, p := range []float64{99.99, 99.98} {
			b.Bids = append(b.Bids, &mdv1.Level{Price: p, Qty: w.bids[p]})
		}
		rep = &mdv1.ViewReply{Result: &mdv1.ViewReply_Book{Book: b}}
	case f.topic == "trade" && q.GetLimit() > 5000 && w.fault != "tape_limit":
		rep.Error = "invalid"
	case f.topic == "trade":
		rep = &mdv1.ViewReply{Result: &mdv1.ViewReply_Tape{Tape: w.page(f, q)}}
	}
	if b, err := proto.Marshal(rep); err == nil {
		m.Respond(b) //nolint:errcheck // the asker timed out
	}
}

func (w *worker) page(f *wfeed, q *mdv1.ViewRequest) *mdv1.TapePage {
	limit := int(q.GetLimit())
	if limit == 0 {
		limit = 1000
	}
	p := &mdv1.TapePage{Head: &mdv1.Cursor{ConnEpoch: w.epoch, Seq: f.seq}, Gaps: w.gaps, ContinuousSinceNs: w.since}
	switch w.fault {
	case "no_gap":
		p.ContinuousSinceNs = 0
	case "gap_missing":
		p.Gaps = nil
	}
	for i := len(w.tape) - 1; i >= 0; i-- {
		e := w.tape[i]
		if b := q.GetBefore(); b != nil && !(e.ConnEpoch < b.ConnEpoch || e.ConnEpoch == b.ConnEpoch && e.Seq < b.Seq) {
			continue
		}
		if q.SinceNs != nil && e.MdTsNs < q.GetSinceNs() {
			break
		}
		if len(p.Events) == limit {
			last := p.Events[limit-1]
			p.More, p.Next = true, &mdv1.Cursor{ConnEpoch: last.ConnEpoch, Seq: last.Seq}
			break
		}
		if w.fault == "tape_event" {
			e = proto.CloneOf(e)
			e.Event.GetTrade().Price++
		}
		p.Events = append(p.Events, e)
	}
	if n := len(p.Events); w.fault == "tape_order" && n > 1 {
		p.Events[0], p.Events[n-1] = p.Events[n-1], p.Events[0]
	}
	return p
}
