package conn

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/exchange"
)

const (
	tapeTicker = "Binance_Spot_BTCUSDT"
	tapeCh     = "btcusdt@depth"
	// tapeUID is the active-table UID the tape fixtures carry (E08-D065).
	tapeUID uint32 = 424242
)

func TestTapeRecordsThroughSetFeeds(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade", "aggtrade", "liquidation", "best_quote")
	h.up(7)

	rep, ok := h.ask("trade", nil)
	if !ok || rep.GetError() != "" || rep.GetTape().GetHead().GetConnEpoch() != 7 || rep.GetTape().GetHead().GetSeq() != 0 || len(rep.GetTape().GetEvents()) != 0 {
		t.Fatalf("empty head %+v ok %v", rep, ok)
	}

	h.at(100)
	h.trade("1/1")
	h.at(200)
	h.trade("1/2")
	h.at(300)
	h.agg("a")
	h.liq("L")
	h.c.mu.Lock()
	h.c.BestQuote(tapeCh, &exchange.BestQuote{Bid: 1, Ask: 2})
	h.c.mu.Unlock()

	rep, ok = h.ask("trade", nil)
	if !ok || rep.GetError() != "" {
		t.Fatalf("trade view %+v", rep)
	}
	ev := rep.GetTape().GetEvents()
	if len(ev) != 2 || ev[0].GetSeq() != 2 || ev[1].GetSeq() != 1 || ev[0].GetConnEpoch() != 7 {
		t.Fatalf("events %+v", ev)
	}
	if ev[0].GetEvent().GetTrade().GetTradeId() != "1/2" || ev[0].GetMdTsNs() != 200 || ev[0].GetEvent().GetUid() != tapeUID {
		t.Fatalf("newest %+v", ev[0])
	}
	head := rep.GetTape().GetHead()
	if head.GetConnEpoch() != 7 || head.GetSeq() != 2 {
		t.Fatalf("head %+v newest %d/%d", head, ev[0].GetConnEpoch(), ev[0].GetSeq())
	}
	if rep.GetTape().GetContinuousSinceNs() != 100 {
		t.Fatalf("continuous %d", rep.GetTape().GetContinuousSinceNs())
	}
	if _, ok := h.ask("best_quote", nil); !ok {
		t.Fatal("best_quote has no responder")
	}
	if other, _ := h.ask("best_quote", nil); other.GetError() != "unsupported" || other.GetTape() != nil {
		t.Fatalf("best_quote %+v", other)
	}
	if agg, _ := h.ask("aggtrade", nil); len(agg.GetTape().GetEvents()) != 1 || agg.GetTape().GetEvents()[0].GetEvent().GetAggTrade().GetTradeId() != "a" {
		t.Fatalf("agg %+v", agg)
	}
	if liq, _ := h.ask("liquidation", nil); len(liq.GetTape().GetEvents()) != 1 || liq.GetTape().GetEvents()[0].GetEvent().GetLiquidation() == nil {
		t.Fatalf("liq %+v", liq)
	}
}

func TestTapeReconnectGap(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade")
	h.at(1000)
	h.up(1)
	h.at(1100)
	h.trade("1/1")
	h.at(1200)
	h.trade("1/2")
	h.at(2000)
	h.down()
	h.at(3000)
	h.up(2)

	rep, _ := h.ask("trade", nil)
	if rep.GetTape().GetHead().GetConnEpoch() != 1 || rep.GetTape().GetHead().GetSeq() != 2 {
		t.Fatalf("head before the next trade %+v", rep.GetTape().GetHead())
	}
	gaps := rep.GetTape().GetGaps()
	if len(gaps) != 1 || gaps[0].GetStartNs() != 2000 || gaps[0].GetEndNs() != 3000 {
		t.Fatalf("gap %+v", gaps)
	}
	if gaps[0].GetLast().GetConnEpoch() != 1 || gaps[0].GetLast().GetSeq() != 2 || gaps[0].GetFirst() != nil {
		t.Fatalf("cursors %+v", gaps[0])
	}
	if rep.GetTape().GetContinuousSinceNs() != 3000 {
		t.Fatalf("continuous %d", rep.GetTape().GetContinuousSinceNs())
	}
	if strings.Join(tapeSeqs(t, rep), ",") != "2,1" {
		t.Fatalf("kept %+v", tapeSeqs(t, rep))
	}

	h.at(3100)
	h.trade("2/1")
	rep, _ = h.ask("trade", nil)
	got := tapeSeqs(t, rep)
	if strings.Join(got, ",") != "1,2,1" || rep.GetTape().GetEvents()[0].GetConnEpoch() != 2 {
		t.Fatalf("after %+v", rep.GetTape().GetEvents())
	}
	gaps = rep.GetTape().GetGaps()
	if len(gaps) != 1 || gaps[0].GetFirst().GetConnEpoch() != 2 || gaps[0].GetFirst().GetSeq() != 1 {
		t.Fatalf("first %+v", gaps)
	}
	if rep.GetTape().GetHead().GetConnEpoch() != 2 || rep.GetTape().GetHead().GetSeq() != 1 {
		t.Fatalf("head %+v", rep.GetTape().GetHead())
	}
}

func TestTapePendingKeepsTheRing(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade")
	h.up(1)
	h.trade("1/1")

	h.c.symbols = stubSymbols{info: tapeInfo(symbol.Halted)}
	h.c.SetDesired(feedsDesired(2, "trade."+tapeTicker))
	rep, ok := h.ask("trade", nil)
	if !ok || len(rep.GetTape().GetEvents()) != 1 {
		t.Fatalf("pending dropped the ring ok %v %+v", ok, rep)
	}
	h.c.mu.Lock()
	n := len(h.c.wanted)
	h.c.mu.Unlock()
	if n != 0 {
		t.Fatal("halted feed stayed in wanted")
	}

	fresh := newTapeBox(t, tapeBoxOptions{})
	fresh.c.symbols = stubSymbols{info: tapeInfo(symbol.Halted)}
	fresh.c.SetDesired(feedsDesired(1, "trade."+tapeTicker))
	if _, ok := fresh.ask("trade", nil); ok {
		t.Fatal("a feed that was never tradable got a responder")
	}

	h.c.symbols = stubSymbols{miss: true}
	h.c.SetDesired(feedsDesired(3, "trade."+tapeTicker))
	if _, ok := h.ask("trade", nil); ok {
		t.Fatal("rejected feed still has a responder")
	}
}

func TestTapeRemovalDropsTheResponder(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("trade")
	h.up(1)
	h.trade("1/1")
	h.c.SetDesired(feedsDesired(2))
	if _, ok := h.ask("trade", nil); ok {
		t.Fatal("removed feed still has a responder")
	}
}

func TestTapeApplyPathDoesNotRecord(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.c.SetDesired(&mdctlv1.Desired{
		Version: &commonv1.Version{Seq: 1},
		Atoms: []*mdctlv1.AtomAssignment{{
			AtomId: "Binance:public:" + tapeCh,
			Feeds:  []string{"trade." + tapeTicker},
		}},
	})
	h.up(1)
	h.trade("x")
	if _, ok := h.ask("trade", nil); ok {
		t.Fatal("apply path subscribed md.view")
	}
}

func TestBookViewSnapshotAndNotSynced(t *testing.T) {
	h := newTapeBox(t, tapeBoxOptions{})
	h.want("orderbook_delta")
	h.up(4)
	if rep, ok := h.ask("orderbook_delta", nil); !ok || rep.GetError() != "not_synced" || rep.GetBook() != nil {
		t.Fatalf("before sync %+v", rep)
	}
	h.c.mu.Lock()
	h.c.Book(tapeCh, &exchange.BookUpdate{
		Snapshot: true, ExchTsNs: 77,
		Bids: []exchange.Level{{Price: 100, Qty: 1}},
		Asks: []exchange.Level{{Price: 101, Qty: 2}},
	})
	h.c.mu.Unlock()
	delta, _ := h.ask("orderbook_delta", nil)
	if delta.GetError() != "" {
		t.Fatalf("delta %s", delta.GetError())
	}
	b := delta.GetBook()
	if b.GetConnEpoch() != 4 || b.GetSeq() == 0 || b.GetMeta().GetExchTsNs() != 77 || b.GetUid() != tapeUID || len(b.GetBids()) != 1 || len(b.GetAsks()) != 1 {
		t.Fatalf("book %+v", b)
	}
	if b.GetBids()[0].GetQty() != 1 || b.GetAsks()[0].GetQty() != 2 {
		t.Fatalf("levels %+v %+v", b.GetBids(), b.GetAsks())
	}

	h.c.mu.Lock()
	sh := h.c.live.books[tapeCh]
	h.c.beginResync(tapeCh, sh, nil)
	h.c.mu.Unlock()
	if rep, _ := h.ask("orderbook_delta", nil); rep.GetError() != "not_synced" {
		t.Fatalf("resync %+v", rep)
	}

	h.c.mu.Lock()
	h.c.Book(tapeCh, &exchange.BookUpdate{
		Snapshot: true, ExchTsNs: 80,
		Bids: []exchange.Level{{Price: 100, Qty: 3}},
		Asks: []exchange.Level{{Price: 101, Qty: 4}},
	})
	h.c.mu.Unlock()
	if rep, _ := h.ask("orderbook_delta", nil); rep.GetError() != "" {
		t.Fatalf("resynced %+v", rep)
	}
	h.down()
	if rep, _ := h.ask("orderbook_delta", nil); rep.GetError() != "not_synced" {
		t.Fatalf("down %+v", rep)
	}
}

type tapeBoxOptions struct {
	window time.Duration
	max    int
	budget int64
}

type tapeBox struct {
	t     *testing.T
	c     *Conn
	clock atomic.Int64
	mu    sync.Mutex
	subs  map[string]func(string, []byte)
	wait  map[string]chan []byte
	n     atomic.Int64
}

func newTapeBox(t *testing.T, opt tapeBoxOptions) *tapeBox {
	t.Helper()
	h := &tapeBox{t: t, subs: map[string]func(string, []byte){}, wait: map[string]chan []byte{}}
	h.clock.Store(1)
	h.c = New(Config{
		Venue: "Binance", Route: "public", Instance: "md",
		Market:        &reconMarket{},
		Symbols:       stubSymbols{info: tapeInfo(symbol.Tradable)},
		TapeWindow:    opt.window,
		TapeMaxEvents: opt.max,
		TapeBudget:    opt.budget,
		Now:           func() time.Time { return time.Unix(0, h.clock.Load()) },
		Publish:       h.publish,
		Subscribe:     h.subscribe,
	})
	return h
}

func tapeInfo(status symbol.Status) *symbol.Info {
	return &symbol.Info{
		UID:        tapeUID,
		Ticker:     symbol.UniversalTicker{Venue: "Binance", Category: symbol.Spot, Symbol: "BTCUSDT"},
		ExchTicker: "BTCUSDT", Status: status,
		Filters: symbol.Filters{symbol.PriceTick: 0.1},
	}
}

func (h *tapeBox) want(topics ...string) {
	h.t.Helper()
	feeds := make([]string, len(topics))
	for i, topic := range topics {
		feeds[i] = topic + "." + tapeTicker
	}
	h.c.SetDesired(feedsDesired(1, feeds...))
}

func (h *tapeBox) up(epoch uint64) {
	h.c.mu.Lock()
	h.c.live = liveAt(h.t, h.c, epoch, nil)
	h.c.mu.Unlock()
}

func (h *tapeBox) down() {
	h.c.mu.Lock()
	h.c.live.out.Down()
	h.c.live = nil
	h.c.mu.Unlock()
}

func (h *tapeBox) at(ns int64) { h.clock.Store(ns) }

func (h *tapeBox) trade(id string) {
	h.c.mu.Lock()
	h.c.Trade(tapeCh, &exchange.Trade{TradeID: id, Price: 1, Qty: 1})
	h.c.mu.Unlock()
}

func (h *tapeBox) agg(id string) {
	h.c.mu.Lock()
	h.c.AggTrade(tapeCh, &exchange.AggTrade{TradeID: id, Price: 1, Qty: 1})
	h.c.mu.Unlock()
}

func (h *tapeBox) liq(id string) {
	h.c.mu.Lock()
	h.c.Liquidation(tapeCh, &exchange.Liquidation{Price: 1, Qty: 1})
	h.c.mu.Unlock()
}

func (h *tapeBox) subscribe(subject string, handler func(string, []byte)) (func(), error) {
	h.mu.Lock()
	h.subs[subject] = handler
	h.mu.Unlock()
	return func() {
		h.mu.Lock()
		delete(h.subs, subject)
		h.mu.Unlock()
	}, nil
}

func (h *tapeBox) publish(subject string, msg []byte) error {
	if !strings.HasPrefix(subject, "_INBOX_") {
		return nil
	}
	h.mu.Lock()
	ch := h.wait[subject]
	delete(h.wait, subject)
	h.mu.Unlock()
	if ch != nil {
		ch <- append([]byte(nil), msg...)
	}
	return nil
}

func (h *tapeBox) ask(topic string, req *mdv1.ViewRequest) (*mdv1.ViewReply, bool) {
	h.t.Helper()
	if req == nil {
		req = &mdv1.ViewRequest{}
	}
	h.mu.Lock()
	fn := h.subs[viewPrefix+"md."+topic+"."+tapeTicker]
	h.mu.Unlock()
	if fn == nil {
		return nil, false
	}
	body, err := proto.Marshal(req)
	if err != nil {
		h.t.Fatal(err)
	}
	inbox := fmt.Sprintf("_INBOX_%d", h.n.Add(1))
	ch := make(chan []byte, 1)
	h.mu.Lock()
	h.wait[inbox] = ch
	h.mu.Unlock()
	fn(inbox, body)
	select {
	case got := <-ch:
		rep := &mdv1.ViewReply{}
		if err := proto.Unmarshal(got, rep); err != nil {
			h.t.Fatal(err)
		}
		return rep, true
	case <-time.After(5 * time.Second):
		h.t.Fatal("md.view timed out")
		return nil, false
	}
}

func tapeSeqs(t *testing.T, rep *mdv1.ViewReply) []string {
	t.Helper()
	if rep.GetError() != "" {
		t.Fatalf("error %s", rep.GetError())
	}
	return seqsOf(rep)
}

func seqsOf(rep *mdv1.ViewReply) []string {
	var out []string
	for _, ev := range rep.GetTape().GetEvents() {
		out = append(out, fmt.Sprintf("%d", ev.GetSeq()))
	}
	return out
}

// liveAt is a connection that is up with this conn_epoch, without a socket. The numbers before it are taken by dials
// that never come up.
func liveAt(t testing.TB, c *Conn, epoch uint64, s exchange.Session) *link {
	t.Helper()
	for {
		l, err := c.out.Dial()
		if err != nil {
			t.Fatal(err)
		}
		if l.Epoch() >= epoch {
			l.Up()
			return newLink(l, s)
		}
		defer l.Down()
	}
}
