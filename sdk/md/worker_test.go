package md

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/envelope"
	"github.com/BullionBear/mftiko/sdk/book"
)

// fakeSYM answers Get from a table and delivers change notices.
type fakeSYM struct {
	mu     sync.Mutex
	rows   map[string]*symv1.SymbolInfo
	down   bool
	notify func(string, []byte)
}

func (s *fakeSYM) Request(_ context.Context, _ string, req, resp proto.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return errors.New("no responders")
	}
	r := s.rows[req.(*symv1.Request).GetGet().GetUniversalTicker()]
	if r == nil {
		return fmt.Errorf("%w: not_found", symbol.ErrNotFound)
	}
	proto.Merge(resp, &symv1.Reply{Result: &symv1.Reply_Info{Info: r}})
	return nil
}

func (s *fakeSYM) Subscribe(_ context.Context, _ string, fn func(string, []byte)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notify = fn
	return nil
}

func (s *fakeSYM) set(ticker string, edit func(*symv1.SymbolInfo)) {
	s.mu.Lock()
	r := &symv1.SymbolInfo{UniversalTicker: ticker, ExchTicker: "BTCUSDT", Uid: 7, Status: symv1.SymbolStatus_SYMBOL_STATUS_TRADABLE,
		Filters: map[string]*symv1.Bound{symbol.PriceTick: {Value: new(float64)}}}
	*r.Filters[symbol.PriceTick].Value = 0.01
	if edit != nil {
		edit(r)
	}
	s.rows[ticker] = r
	fn := s.notify
	s.mu.Unlock()
	if fn != nil {
		fn("sym.v1.changed.Binance.Spot", nil)
	}
}

type fakeSource struct{ accept func(Feed) error }

func (s fakeSource) Accept(f Feed) error              { return s.accept(f) }
func (fakeSource) Run(context.Context, *Worker) error { return nil }

type box struct {
	t    *testing.T
	w    *Worker
	sym  *fakeSYM
	mu   sync.Mutex
	rep  *mdctlv1.Report
	msgs map[string][][]byte
	seq  uint64
}

func newBox(t *testing.T, accept func(Feed) error) *box {
	t.Helper()
	b := &box{t: t, sym: &fakeSYM{rows: map[string]*symv1.SymbolInfo{}}, msgs: map[string][][]byte{}}
	b.w = newWorker(fakeSource{accept}, b.sym, zerolog.Nop())
	b.w.pub = NewPublisher(PublisherConfig{
		FeedPrefix: "f", ViewPrefix: "v", Epoch: 4,
		Publish: func(subject string, msg []byte) error {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.msgs[subject] = append(b.msgs[subject], msg)
			return nil
		},
		Report: func(r *mdctlv1.Report) error {
			b.mu.Lock()
			defer b.mu.Unlock()
			b.rep = r
			return nil
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { b.w.follow(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return b
}

func (b *box) want(feeds ...string) {
	b.seq++
	b.w.want(&mdctlv1.Desired{Version: &commonv1.Version{Seq: b.seq}, Atoms: []*mdctlv1.AtomAssignment{{Feeds: feeds}}})
}

// state waits for a feed to be reported as want, "STATE reason".
func (b *box) state(feed, want string) {
	b.t.Helper()
	got := ""
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		b.mu.Lock()
		got = "missing"
		for _, f := range b.rep.GetFeeds() {
			if f.GetFeed() == feed {
				got = strings.TrimSpace(strings.TrimPrefix(f.GetState().String(), "FEED_STATE_") + " " + f.GetReason())
			}
		}
		b.mu.Unlock()
		if got == want {
			return
		}
	}
	b.t.Fatalf("%s is %q, want %q", feed, got, want)
}

func (b *box) feeds() string {
	var out []string
	for _, f := range b.w.Feeds() {
		out = append(out, fmt.Sprintf("%s#%d", f.Key(), f.UID))
	}
	return strings.Join(out, " ")
}

func (b *box) sent(feed string) (epoch, seq uint64, ev *mdv1.FeedEvent) {
	b.t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.msgs["f."+feed]
	if len(m) == 0 {
		b.t.Fatalf("nothing was published on %s", feed)
	}
	_, epoch, seq, _, payload, err := envelope.Parse(m[len(m)-1])
	if err != nil {
		b.t.Fatal(err)
	}
	ev = &mdv1.FeedEvent{}
	if err := proto.Unmarshal(payload, ev); err != nil {
		b.t.Fatal(err)
	}
	return epoch, seq, ev
}

const (
	btc   = "Binance_Spot_BTCUSDT"
	trade = "trade." + btc
)

func TestWorkerFeedStates(t *testing.T) {
	asked := 0
	b := newBox(t, func(f Feed) error {
		asked++
		if f.Topic != "trade" {
			return errors.New("unsupported")
		}
		return nil
	})
	b.sym.down = true
	b.want(trade, "greeks."+btc, "trade.Binance_Spot_NOSUCH", "nonsense")
	b.state("nonsense", "REJECTED bad feed")
	b.state(trade, "PENDING sym has not answered") // SYM being away is not a reason to reject
	b.sym.mu.Lock()
	b.sym.down = false
	b.sym.mu.Unlock()
	b.sym.set(btc, nil)
	b.state(trade, "PENDING not subscribed yet")
	b.state("greeks."+btc, "REJECTED unsupported")
	b.state("trade.Binance_Spot_NOSUCH", "REJECTED not listed")
	if got := b.feeds(); got != trade+"#7" {
		t.Fatalf("feeds %q", got)
	}

	l, err := b.w.Dial()
	if err != nil {
		t.Fatal(err)
	}
	if l.Epoch() != 5 {
		t.Fatalf("conn_epoch %d after 4", l.Epoch())
	}
	f := b.w.Feeds()[0]
	ev := func() *mdv1.FeedEvent { return Event(&mdv1.Trade{TradeId: "x", Price: 1, Qty: 1}) }
	if l.Send(f, ev()) {
		t.Fatal("an event was published before Up")
	}
	l.Up()
	l.Subscribed(f)
	b.state(trade, "SUBSCRIBED")
	if !l.Send(f, ev()) || l.Send(Feed{Topic: "trade", Ticker: "Binance_Spot_ETHUSDT", UID: 1}, ev()) {
		t.Fatal("only a feed on the list is published")
	}

	// Halted: out of Feeds, and what still arrives is dropped. Tradable again: the source has to subscribe again.
	b.sym.set(btc, func(r *symv1.SymbolInfo) { r.Status = symv1.SymbolStatus_SYMBOL_STATUS_HALTED })
	b.state(trade, "PENDING HALTED")
	if b.feeds() != "" || l.Send(f, ev()) {
		t.Fatal("a halted feed is still served")
	}
	b.sym.set(btc, nil)
	b.state(trade, "PENDING not subscribed yet")
	l.Subscribed(f)
	b.state(trade, "SUBSCRIBED")

	// Relisted: the same stream, a new UID, also for a caller that still has the old Feed.
	b.sym.set(btc, func(r *symv1.SymbolInfo) { r.Uid = 8 })
	for end := time.Now().Add(5 * time.Second); b.feeds() != trade+"#8"; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("feeds %q", b.feeds())
		}
	}
	b.state(trade, "SUBSCRIBED")
	l.Send(f, ev())
	if epoch, seq, ev := b.sent(trade); epoch != 5 || seq != 2 || ev.GetUid() != 8 {
		t.Fatalf("epoch %d seq %d uid %d", epoch, seq, ev.GetUid())
	}

	l.Down()
	b.state(trade, "PENDING not subscribed yet")
	if l.Send(f, ev()) {
		t.Fatal("an event was published after Down")
	}
	l2, err := b.w.Dial()
	if err != nil {
		t.Fatal(err)
	}
	l2.Up()
	l2.Refuse(f, "no permission")
	b.state(trade, "REJECTED no permission")
	if b.feeds() != "" {
		t.Fatal("a refused feed is still served")
	}
	if asked != 2 {
		t.Errorf("Accept was asked %d times for 2 feeds", asked)
	}
	b.want()
	b.state(trade, "missing")
}

// A connection replaced before it ends leaves no gap: the new one takes the feeds while the old one still serves them.
func TestTakeLeavesNoGap(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade", "orderbook_delta")
	h.at(10)
	h.up(1)
	h.trade("a")
	old := h.l
	next := linkAt(t, h.p, 2)
	next.Up()
	f, bookFeed := tapeFeed("trade"), tapeFeed(TopicBook)
	bookFeed.Info = &symbol.Info{Filters: symbol.Filters{symbol.PriceTick: 1}}
	ev := func(id string) *mdv1.FeedEvent { return Event(&mdv1.Trade{TradeId: id, Price: 1, Qty: 1}) }
	if next.Send(f, ev("dup")) {
		t.Fatal("two connections publish one feed")
	}
	ob, err := next.Book(bookFeed)
	if err != nil {
		t.Fatal(err)
	}
	if ob.Reset(1, []book.Level{{Price: 1, Size: 1}}, nil) || ob.Synced() {
		t.Fatal("a book of a connection that does not have the feed was published")
	}
	h.at(20)
	if !next.Take(f, bookFeed) {
		t.Fatal("take")
	}
	if old.Send(f, ev("late")) {
		t.Fatal("the old connection still publishes")
	}
	if !next.Send(f, ev("b")) || !ob.Reset(1, []book.Level{{Price: 1, Size: 1}}, nil) {
		t.Fatal("the new connection does not publish")
	}
	h.at(30)
	old.Down()
	rep, _ := h.ask("trade", nil)
	if tape := rep.GetTape(); len(tape.GetGaps()) != 0 || strings.Join(tapeSeqs(t, rep), ",") != "1,1" || tape.GetContinuousSinceNs() != 10 {
		t.Fatalf("tape %+v", tape)
	}
	if rep, _ := h.ask(TopicBook, nil); rep.GetBook().GetConnEpoch() != 2 || rep.GetBook().GetSeq() != 1 {
		t.Fatalf("book %+v", rep)
	}
	if old.Take(f) {
		t.Fatal("a feed went back to an older conn_epoch")
	}
}

// The replacement took the feed and died, and the old connection is still there: the feed waits for a third one, since a
// conn_epoch that goes back would make subscribers drop what follows.
func TestFeedNeverGoesBack(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade")
	h.up(1)
	h.trade("a")
	old, f := h.l, tapeFeed("trade")
	ev := func(id string) *mdv1.FeedEvent { return Event(&mdv1.Trade{TradeId: id, Price: 1, Qty: 1}) }
	next := linkAt(t, h.p, 2)
	next.Up()
	if !next.Take(f) || !next.Send(f, ev("b")) {
		t.Fatal("take")
	}
	next.Down()
	if old.Send(f, ev("c")) || old.Take(f) {
		t.Fatal("the feed went back to conn_epoch 1")
	}
	third := linkAt(t, h.p, 3)
	third.Up()
	if !third.Send(f, ev("d")) {
		t.Fatal("the feed is lost")
	}
}

// Numbers are unique among dials that overlap, and one that never came up gives its number back.
func TestDialNumbers(t *testing.T) {
	var got []uint64
	p := NewPublisher(PublisherConfig{Epoch: 9, Report: func(r *mdctlv1.Report) error { got = append(got, r.GetConnEpoch()); return nil }})
	dial := func() *Link {
		l, err := p.Dial()
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	a := dial()
	a.Down()
	b, c := dial(), dial()
	c.Up()
	b.Down()
	d := dial()
	if a.Epoch() != 10 || b.Epoch() != 10 || c.Epoch() != 11 || d.Epoch() != 12 || !slices.Equal(got, []uint64{10, 10, 11, 12}) {
		t.Fatalf("%d %d %d %d, reported %v", a.Epoch(), b.Epoch(), c.Epoch(), d.Epoch(), got)
	}
	fail := NewPublisher(PublisherConfig{Report: func(*mdctlv1.Report) error { return errors.New("gone") }})
	if _, err := fail.Dial(); err == nil {
		t.Fatal("a number that was not reported was handed out")
	}
}

func TestCredentialsDoNotPrint(t *testing.T) {
	c := &Credentials{KeyType: "hmac", Key: "KEY", Secret: "SECRET", Passphrase: "PASS"}
	in := Init{Credentials: c}
	for _, s := range []string{fmt.Sprint(c), fmt.Sprintf("%v %+v %#v", *c, c, c), fmt.Sprintf("%+v", in), fmt.Sprintf("%#v", *in.Credentials)} {
		if strings.Contains(s, "SECRET") || strings.Contains(s, "PASS") || strings.Contains(s, "KEY") {
			t.Errorf("%q", s)
		}
	}
}

func TestEventCoversEveryKind(t *testing.T) {
	fields := (&mdv1.FeedEvent{}).ProtoReflect().Descriptor().Oneofs().ByName("event").Fields()
	for i := range fields.Len() {
		ev := (&mdv1.FeedEvent{}).ProtoReflect()
		m := ev.NewField(fields.Get(i)).Message().Interface()
		got := Event(m)
		if got == nil || got.ProtoReflect().WhichOneof(fields.Get(i).ContainingOneof()) != fields.Get(i) {
			t.Errorf("%s: %v", fields.Get(i).Name(), got)
		}
	}
	if Event(&mdv1.Level{}) != nil {
		t.Error("a Level is not an event")
	}
}
