package main

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/envelope"
	"github.com/BullionBear/mftiko/sdk/book"
	"github.com/BullionBear/mftiko/sdk/md"
)

// host is the platform's side in the test's process: a real md.Publisher, what it published, and md.view.
type host struct {
	pub     *md.Publisher
	changed chan struct{}

	mu    sync.Mutex
	feeds []md.Feed
	sent  map[string][]sent
	views map[string]func(string, []byte)
	reply []byte
}

type sent struct {
	epoch, seq uint64
	ev         *mdv1.FeedEvent
}

func newHost() *host {
	h := &host{changed: make(chan struct{}, 1), sent: map[string][]sent{}, views: map[string]func(string, []byte){}}
	h.pub = md.NewPublisher(md.PublisherConfig{
		FeedPrefix: "f", ViewPrefix: "v",
		Publish: func(subject string, msg []byte) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			if rest, ok := strings.CutPrefix(subject, "f."); ok {
				_, epoch, seq, _, payload, err := envelope.Parse(msg)
				ev := &mdv1.FeedEvent{}
				if err = errors.Join(err, proto.Unmarshal(payload, ev)); err != nil {
					return err
				}
				h.sent[rest] = append(h.sent[rest], sent{epoch, seq, ev})
				return nil
			}
			h.reply = slices.Clone(msg)
			return nil
		},
		Subscribe: func(subject string, f func(string, []byte)) (func(), error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.views[subject] = f
			return func() {}, nil
		},
	})
	return h
}

func (h *host) Dial() (*md.Link, error)  { return h.pub.Dial() }
func (h *host) Changed() <-chan struct{} { return h.changed }
func (h *host) Feeds() []md.Feed {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.feeds)
}

func (h *host) ask(names ...string) {
	var list []md.Status
	var feeds []md.Feed
	for i, n := range names {
		topic, ticker, _ := strings.Cut(n, ".")
		u, err := symbol.Parse(ticker)
		if err != nil {
			panic(err)
		}
		f := md.Feed{Topic: topic, Ticker: ticker, UID: uint32(i + 1), Info: &symbol.Info{
			UID: uint32(i + 1), Ticker: u, ExchTicker: u.Symbol, Status: symbol.Tradable, Filters: symbol.Filters{symbol.PriceTick: 0.01},
		}}
		feeds = append(feeds, f)
		list = append(list, md.Status{Feed: f, State: mdctlv1.FeedState_FEED_STATE_SUBSCRIBED, Open: true})
	}
	h.pub.SetFeeds(list)
	h.pub.Flush()
	h.mu.Lock()
	h.feeds = feeds
	h.mu.Unlock()
	notify(h.changed)
}

func (h *host) got(feed string) []sent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.sent[feed])
}

// resets is how often a book started over.
func (h *host) resets(feed string) (n int) {
	for _, m := range h.got(feed) {
		if m.ev.GetOrderBookDelta().GetReset_() {
			n++
		}
	}
	return n
}

// view asks md.view.
func (h *host) view(t *testing.T, feed string) *mdv1.ViewReply {
	t.Helper()
	h.mu.Lock()
	f := h.views["v."+feed]
	h.mu.Unlock()
	if f == nil {
		t.Fatalf("%s: no md.view", feed)
	}
	req, _ := proto.Marshal(&mdv1.ViewRequest{Limit: 5000})
	f("reply", req)
	h.mu.Lock()
	defer h.mu.Unlock()
	rep := &mdv1.ViewReply{}
	if err := proto.Unmarshal(h.reply, rep); err != nil {
		t.Fatal(err)
	}
	return rep
}

func (h *host) gaps(t *testing.T, feed string) int { return len(h.view(t, feed).GetTape().GetGaps()) }

// start runs the worker's engine against v.
func start(t *testing.T, v *venue, set func(*source)) (*host, func()) {
	t.Helper()
	src := &source{p: v.params(), key: testKey, log: zerolog.New(zerolog.NewTestWriter(t)), maxAge: time.Hour, overlap: time.Minute}
	if set != nil {
		set(src)
	}
	h := newHost()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- newEngine(src, h).run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("the engine did not stop")
		}
	})
	t.Cleanup(stop)
	return h, stop
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("not in 15 s: %s", what)
}

// order checks what holds for every feed: conn_epoch never goes back, and seq counts from 1 in each.
func order(t *testing.T, feed string, all []sent) (epochs int) {
	t.Helper()
	var last sent
	for i, m := range all {
		switch {
		case i == 0 || m.epoch > last.epoch:
			epochs++
			if m.seq != 1 {
				t.Fatalf("%s: epoch %d starts at seq %d", feed, m.epoch, m.seq)
			}
		case m.epoch < last.epoch || m.seq != last.seq+1:
			t.Fatalf("%s: %d/%d after %d/%d", feed, m.epoch, m.seq, last.epoch, last.seq)
		}
		last = m
	}
	return epochs
}

// trades checks the ids: never twice, and with whole, none missing.
func (v *venue) trades(t *testing.T, h *host, feed string, whole bool) (epochs int) {
	t.Helper()
	all := h.got(feed)
	epochs = order(t, feed, all)
	last := int64(0)
	for _, m := range all {
		id, err := strconv.ParseInt(m.ev.GetTrade().GetTradeId(), 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if last != 0 && (id <= last || whole && id != last+1) {
			t.Fatalf("%s: trade %d after %d (conn_epoch %d, seq %d)", feed, id, last, m.epoch, m.seq)
		}
		last = id
	}
	return epochs
}

// quotes checks the times, which are unique at this venue. whole: none is missing.
func (v *venue) quotes(t *testing.T, h *host, feed string, whole bool) (epochs int) {
	t.Helper()
	all := h.got(feed)
	epochs = order(t, feed, all)
	v.mu.Lock()
	truth := slices.Clone(v.markets[symbolIn(feed)].quotes)
	v.mu.Unlock()
	at := -1
	for _, m := range all {
		i, ok := slices.BinarySearch(truth, m.ev.GetBestQuote().GetMeta().GetExchTsNs())
		if !ok || i <= at || whole && at >= 0 && i != at+1 {
			t.Fatalf("%s: quote %d after %d (conn_epoch %d, seq %d)", feed, i, at, m.epoch, m.seq)
		}
		at = i
	}
	return epochs
}

func symbolIn(feed string) string { return feed[strings.LastIndex(feed, "_")+1:] }

// books rebuilds the book as a strategy does, and compares it with the venue's after every message that has a time.
func (v *venue) books(t *testing.T, h *host, feed string) (epochs, compared int) {
	t.Helper()
	all := h.got(feed)
	epochs = order(t, feed, all)
	v.mu.Lock()
	defer v.mu.Unlock()
	m := v.markets[symbolIn(feed)]
	var ob *book.OrderBook
	epoch := uint64(0)
	for _, s := range all {
		d := s.ev.GetOrderBookDelta()
		if s.epoch != epoch && !d.GetReset_() {
			t.Fatalf("%s: conn_epoch %d does not start with a reset", feed, s.epoch)
		}
		epoch = s.epoch
		if d.GetReset_() {
			ob, _ = book.New(book.DefaultN, 0.01)
		}
		ob.Apply(levelsOf(d.GetBids()), levelsOf(d.GetAsks()))
		ts := d.GetMeta().GetExchTsNs()
		if ts == 0 {
			continue // a snapshot of the REST side, which has no time
		}
		want, ok := m.at[ts]
		if !ok {
			t.Fatalf("%s: a book at %d, when the venue had none", feed, ts)
		}
		same(t, feed, s, md.BookLevels(ob, true), want.bids, -1)
		same(t, feed, s, md.BookLevels(ob, false), want.asks, 1)
		compared++
	}
	return epochs, compared
}

func same(t *testing.T, feed string, at sent, got []*mdv1.Level, want map[int64]int64, dir int64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s at %d/%d: %d levels, the venue has %d", feed, at.epoch, at.seq, len(got), len(want))
	}
	last := int64(math.MinInt64)
	for _, l := range got {
		tick := int64(math.Round(l.Price * 100))
		if want[tick] == 0 || float64(want[tick])/100 != l.Qty || tick*dir <= last {
			t.Fatalf("%s at %d/%d: %v, the venue has %d", feed, at.epoch, at.seq, l, want[tick])
		}
		last = tick * dir
	}
}

func levelsOf(in []*mdv1.Level) []book.Level {
	out := make([]book.Level, len(in))
	for i, l := range in {
		out[i] = book.Level{Price: l.Price, Size: l.Qty}
	}
	return out
}

const (
	btcTrade = "trade.Binance_Spot_BTCUSDT"
	btcQuote = "bestquote.Binance_Spot_BTCUSDT"
	btcBook  = "orderbook_delta.Binance_Spot_BTCUSDT"
	ethTrade = "trade.Binance_Spot_ETHUSDT"
	ethQuote = "bestquote.Binance_Spot_ETHUSDT"
	ethBook  = "orderbook_delta.Binance_Spot_ETHUSDT"
)

func epochOf(all []sent) uint64 {
	if len(all) == 0 {
		return 0
	}
	return all[len(all)-1].epoch
}

func TestPublishes(t *testing.T) {
	v := newVenue(t, "BTCUSDT", "ETHUSDT")
	// Both books are told to wait first, so that updates are there when the old snapshots come: without one, an old
	// snapshot cannot be told from a new one, and the next update starts the book over.
	v.restBusy, v.restOld = 2, 2
	h, stop := start(t, v, nil)
	h.ask(btcTrade, btcQuote, btcBook, ethBook)
	defer v.run("BTCUSDT", "ETHUSDT")()
	eventually(t, "events of every feed", func() bool {
		return len(h.got(btcTrade)) > 200 && len(h.got(btcQuote)) > 200 && len(h.got(btcBook)) > 200 && len(h.got(ethBook)) > 200
	})
	if b := h.view(t, btcBook).GetBook(); len(b.GetBids()) == 0 || len(b.GetAsks()) == 0 {
		t.Errorf("md.view has no book: %v", b)
	}
	// Taken off the list and put back: it starts again on the same connection.
	h.ask(btcTrade, ethBook)
	eventually(t, "the venue sends less", func() bool { v.mu.Lock(); defer v.mu.Unlock(); return len(v.conns[0].subs) == 2 })
	n := len(h.got(btcBook))
	h.ask(btcTrade, btcBook, ethBook)
	eventually(t, "the book again", func() bool { return len(h.got(btcBook)) > n+100 })
	stop()
	v.trades(t, h, btcTrade, true)
	v.quotes(t, h, btcQuote, true)
	// BTCUSDT was subscribed twice. The old snapshots were not published.
	for f, want := range map[string]int{btcBook: 2, ethBook: 1} {
		if epochs, n := v.books(t, h, f); epochs != 1 || n < 200 || h.resets(f) != want {
			t.Errorf("%s: %d connections, %d books compared, %d resets, not %d", f, epochs, n, h.resets(f), want)
		}
	}
	tr := h.got(btcTrade)[0].ev.GetTrade()
	if tr.Price < 99 || tr.Price > 101 || tr.Qty <= 0 || tr.Side == commonv1.Side_SIDE_UNSPECIFIED || h.got(btcTrade)[0].ev.Uid != 1 {
		t.Errorf("trade %v", h.got(btcTrade)[0].ev)
	}
}

// A connection that is replaced before the venue ends it loses nothing and sends nothing twice.
func TestReplacement(t *testing.T) {
	for _, c := range []struct {
		name string
		set  func(*source)
		act  func(*venue)
	}{
		{"by age", func(s *source) { s.maxAge = 2500 * time.Millisecond }, func(*venue) {}},
		{"serverShutdown", nil, func(v *venue) { v.shutdown(3 * time.Second) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := newVenue(t, "BTCUSDT", "ETHUSDT")
			h, stop := start(t, v, func(s *source) {
				s.overlap = 1200 * time.Millisecond
				if c.set != nil {
					c.set(s)
				}
			})
			// Nothing happens on ETHUSDT until the end, but for its first moment.
			h.ask(btcTrade, btcQuote, btcBook, ethTrade, ethQuote, ethBook)
			halt := v.run("BTCUSDT")
			defer func() { halt() }()
			eventually(t, "a first connection", func() bool { return len(h.got(btcBook)) > 100 && len(h.got(ethBook)) == 1 })
			for len(h.got(ethTrade)) == 0 {
				v.step("ETHUSDT")
				time.Sleep(30 * time.Millisecond)
			}
			want := epochOf(h.got(btcBook)) + 1
			c.act(v)
			eventually(t, "BTCUSDT on another connection", func() bool { return epochOf(h.got(btcTrade)) >= want && epochOf(h.got(btcBook)) >= want })
			eventually(t, "the quiet book on another connection", func() bool { return epochOf(h.got(ethBook)) >= want })
			eventually(t, "one connection", func() bool { return v.live() == 1 })
			for range 40 {
				v.step("ETHUSDT")
				time.Sleep(2 * time.Millisecond)
			}
			time.Sleep(300 * time.Millisecond)
			for _, f := range []string{btcTrade, ethTrade} {
				if n := h.gaps(t, f); n != 0 {
					t.Errorf("%s: the tape has %d gaps", f, n)
				}
			}
			halt()
			halt = func() {}
			stop()
			for _, s := range []string{"BTCUSDT", "ETHUSDT"} {
				if n := v.trades(t, h, "trade.Binance_Spot_"+s, true); n < 2 {
					t.Errorf("%s trades: %d connections", s, n)
				}
				if n := v.quotes(t, h, "bestquote.Binance_Spot_"+s, true); n < 2 {
					t.Errorf("%s quotes: %d connections", s, n)
				}
				epochs, n := v.books(t, h, "orderbook_delta.Binance_Spot_"+s)
				if epochs < 2 || n < 40 {
					t.Errorf("%s book: %d connections, %d books compared", s, epochs, n)
				}
			}
		})
	}
}

// The replacement is lost when it has taken the busy feeds and the quiet ones are still on the old connection. The busy
// ones wait for the connection after it: conn_epoch does not go back, not even when the list of feeds changes.
func TestReplacementLost(t *testing.T) {
	v := newVenue(t, "BTCUSDT", "ETHUSDT")
	h, stop := start(t, v, func(s *source) { s.overlap = 3 * time.Second })
	h.ask(btcTrade, btcQuote, btcBook, ethBook)
	defer v.run("BTCUSDT")()
	eventually(t, "events", func() bool { return len(h.got(btcBook)) > 50 && len(h.got(ethBook)) == 1 && len(h.got(btcTrade)) > 5 })
	v.shutdown(time.Minute)
	eventually(t, "the busy feeds on the replacement", func() bool {
		return epochOf(h.got(btcTrade)) == 2 && epochOf(h.got(btcQuote)) == 2 && epochOf(h.got(btcBook)) == 2
	})
	v.drop(func(i int, _ *vconn) bool { return i == 1 })
	eventually(t, "the replacement gone", func() bool { return v.live() == 1 })
	h.ask(btcTrade, btcQuote, btcBook, ethBook, ethTrade) // subscribed on the old connection, which is all there is
	eventually(t, "the busy feeds on the third connection", func() bool {
		return epochOf(h.got(btcTrade)) == 3 && epochOf(h.got(btcQuote)) == 3 && epochOf(h.got(btcBook)) == 3
	})
	eventually(t, "the quiet one too, at its time", func() bool { return epochOf(h.got(ethBook)) == 3 })
	time.Sleep(100 * time.Millisecond)
	stop()
	v.trades(t, h, btcTrade, false)
	v.quotes(t, h, btcQuote, false)
	v.books(t, h, btcBook)
	if epochs, _ := v.books(t, h, ethBook); epochs != 2 {
		t.Errorf("the quiet book was on %d connections, not on the first and the third", epochs)
	}
}

// A connection that is lost leaves a gap, which the tape names. The book has none: it starts over.
func TestLostConnection(t *testing.T) {
	v := newVenue(t, "BTCUSDT")
	h, stop := start(t, v, nil)
	h.ask(btcTrade, btcQuote, btcBook)
	defer v.run("BTCUSDT")()
	eventually(t, "events", func() bool { return len(h.got(btcBook)) > 100 && len(h.got(btcTrade)) > 10 })
	v.drop(func(int, *vconn) bool { return true })
	eventually(t, "events of the next connection", func() bool {
		return epochOf(h.got(btcBook)) == 2 && epochOf(h.got(btcTrade)) == 2 && epochOf(h.got(btcQuote)) == 2 && h.view(t, btcBook).GetBook() != nil
	})
	time.Sleep(200 * time.Millisecond)
	if n := h.gaps(t, btcTrade); n != 1 {
		t.Errorf("the tape has %d gaps, not 1", n)
	}
	stop()
	v.trades(t, h, btcTrade, false)
	v.quotes(t, h, btcQuote, false)
	if epochs, n := v.books(t, h, btcBook); epochs != 2 || n < 100 {
		t.Errorf("%d connections, %d books compared", epochs, n)
	}
}

// A depth update that never came is noticed by the ids, and the book starts over on the same connection.
func TestLostDepthUpdate(t *testing.T) {
	v := newVenue(t, "BTCUSDT")
	h, stop := start(t, v, nil)
	h.ask(btcBook)
	defer v.run("BTCUSDT")()
	eventually(t, "a book", func() bool { return len(h.got(btcBook)) > 50 })
	v.mu.Lock()
	v.loseDiff = 1
	v.mu.Unlock()
	eventually(t, "another reset", func() bool { return h.resets(btcBook) == 2 })
	n := len(h.got(btcBook))
	eventually(t, "increments after it", func() bool { return len(h.got(btcBook)) > n+100 })
	stop()
	if epochs, _ := v.books(t, h, btcBook); epochs != 1 {
		t.Errorf("%d connections", epochs)
	}
}

// Whatever happens to the connections, in whatever order: no trade twice, no conn_epoch that goes back, no book that
// the venue did not have, and in the end every feed is served.
func TestTrouble(t *testing.T) {
	rounds := 6
	if testing.Short() {
		rounds = 2
	}
	for i := range rounds {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()
			v := newVenue(t, "BTCUSDT", "ETHUSDT")
			h, stop := start(t, v, func(s *source) {
				s.maxAge = time.Duration(400+rand.IntN(900)) * time.Millisecond
				s.overlap = time.Duration(100+rand.IntN(500)) * time.Millisecond
			})
			feeds := []string{btcTrade, btcQuote, btcBook, ethTrade, ethQuote, ethBook}
			h.ask(feeds...)
			defer v.run("BTCUSDT", "ETHUSDT")()
			for end := time.Now().Add(6 * time.Second); time.Now().Before(end); time.Sleep(time.Duration(rand.IntN(400)) * time.Millisecond) {
				switch rand.IntN(6) {
				case 0:
					v.drop(func(i int, _ *vconn) bool { return i == 0 })
				case 1:
					v.drop(func(i int, _ *vconn) bool { return i == 1 })
				case 2:
					v.shutdown(time.Duration(rand.IntN(1500)) * time.Millisecond)
				case 3, 4:
					v.mu.Lock()
					v.loseDiff, v.restOld = rand.IntN(2), rand.IntN(2)
					v.mu.Unlock()
				case 5:
					h.ask(feeds[rand.IntN(3):]...)
					time.Sleep(time.Duration(rand.IntN(100)) * time.Millisecond)
					h.ask(feeds...)
				}
			}
			n := map[string]int{}
			for _, f := range feeds {
				n[f] = len(h.got(f))
			}
			for _, f := range feeds {
				eventually(t, f+" goes on", func() bool { return len(h.got(f)) > n[f]+50 })
			}
			stop()
			v.trades(t, h, btcTrade, false)
			v.trades(t, h, ethTrade, false)
			v.quotes(t, h, btcQuote, false)
			v.quotes(t, h, ethQuote, false)
			v.books(t, h, btcBook)
			v.books(t, h, ethBook)
		})
	}
}

func TestDialErrors(t *testing.T) {
	v := newVenue(t, "BTCUSDT")
	dial := func(url, key string) error {
		p := v.params()
		if url != "" {
			p.WSURL = url
		}
		_, _, err := newEngine(&source{p: p, key: key, log: zerolog.Nop()}, newHost()).dial(context.Background())
		return err
	}
	if err := dial("", "wrong-api-key"); err == nil || !strings.Contains(err.Error(), "401") || !strings.Contains(err.Error(), "-2015") || strings.Contains(err.Error(), "wrong-api-key") {
		t.Errorf("a wrong key: %v", err)
	}
	// The key does not follow a redirect.
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("the redirect was followed") }))
	defer other.Close()
	moved := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	defer moved.Close()
	if err := dial("ws"+strings.TrimPrefix(moved.URL, "http"), testKey); err == nil || !strings.Contains(err.Error(), "307") {
		t.Errorf("a redirect: %v", err)
	}
}

func TestOpen(t *testing.T) {
	key := &md.Credentials{KeyType: "ed25519", Key: "the-key", Secret: "the-secret"}
	for _, c := range []struct {
		params string
		creds  *md.Credentials
		want   string // in the error; empty is none
	}{
		{"", key, ""},
		{`{"ws_url":"ws://127.0.0.1:1/ws","rest_url":"http://[::1]:2/","max_age_s":60,"overlap_s":5,"depth":100}`, key, ""},
		{"", nil, "api_id"},
		{"", &md.Credentials{KeyType: "hmac", Key: "the-key"}, "ed25519"},
		{"", &md.Credentials{KeyType: "ed25519"}, "no API key"},
		{`{"ws_url":"ws://example.com/ws"}`, key, "wss://"},
		{`{"ws_url":"ws://127.0.0.1.example.com/ws"}`, key, "wss://"},
		{`{"rest_url":"ftp://api.binance.com"}`, key, "https://"},
		{`{"max_age_s":90000}`, key, "max_age_s"},
		{`{"overlap":3}`, key, "overlap"},
		{`{"depth":0}`, key, "depth"},
	} {
		_, err := open(context.Background(), md.Init{Params: []byte(c.params), Credentials: c.creds})
		if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s %v: %v, want %q", c.params, c.creds, err, c.want)
		}
		if err != nil && (strings.Contains(err.Error(), "the-key") || strings.Contains(err.Error(), "the-secret")) {
			t.Errorf("the error quotes the credentials: %v", err)
		}
	}
}

func TestAccept(t *testing.T) {
	feed := func(topic, ticker string, tick float64) md.Feed {
		u, err := symbol.Parse(ticker)
		if err != nil {
			t.Fatal(err)
		}
		return md.Feed{Topic: topic, Ticker: ticker, Info: &symbol.Info{Ticker: u, ExchTicker: u.Symbol, Filters: symbol.Filters{symbol.PriceTick: tick}}}
	}
	for _, c := range []struct {
		f  md.Feed
		ok bool
	}{
		{feed("trade", "Binance_Spot_BTCUSDT", 0), true},
		{feed("bestquote", "Binance_Spot_BTCUSDT", 0), true},
		{feed("orderbook_delta", "Binance_Spot_BTCUSDT", 0.01), true},
		{feed("orderbook_delta", "Binance_Spot_BTCUSDT", 0), false},
		{feed("aggtrade", "Binance_Spot_BTCUSDT", 0.01), false},
		{feed("trade", "BinanceUM_Perp_BTCUSDT", 0.01), false},
		{feed("trade", "Okx_Spot_BTCUSDT", 0.01), false},
	} {
		if err := (&source{}).Accept(c.f); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.f.Key(), err)
		}
	}
}

func TestPace(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 20, 0, time.UTC)
	for _, c := range []struct {
		status int
		header map[string]string
		want   time.Duration
	}{
		{200, map[string]string{"X-MBX-USED-WEIGHT-1M": "3999"}, 0},
		{200, map[string]string{"X-MBX-USED-WEIGHT-1M": "4000"}, 40 * time.Second},
		{429, map[string]string{"Retry-After": "7"}, 7 * time.Second},
		{418, map[string]string{"Retry-After": "300"}, 300 * time.Second},
		{429, nil, time.Minute},
	} {
		r, h := newREST("", 1000), http.Header{}
		for k, v := range c.header {
			h.Set(k, v)
		}
		r.pace(&http.Response{StatusCode: c.status, Header: h}, now)
		if c.want == 0 && !r.until.IsZero() || c.want != 0 && !r.until.Equal(now.Add(c.want)) {
			t.Errorf("%d %v: until %v", c.status, c.header, r.until)
		}
	}
}
