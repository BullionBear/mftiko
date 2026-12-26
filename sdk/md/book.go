package md

import (
	"fmt"

	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/sdk/book"
)

// Book is the local book of one orderbook_delta feed on one Link. It publishes what it is given and keeps the window
// that md.view answers from (PROTOCOL §13.6, §13.7). Use it from one goroutine.
//
// It knows nothing of the venue's sequence numbers. The caller applies the updates in order, and when one is missing
// calls Lost, gets a new snapshot, and calls Reset.
type Book struct {
	l    *Link
	f    Feed
	tick float64
	ob   *book.OrderBook // nil: not in sync
}

// Book is f's book on this Link. md.view answers not_synced until Reset. It needs the instrument's price tick.
func (l *Link) Book(f Feed) (*Book, error) {
	if f.Topic != TopicBook || f.Info == nil {
		return nil, fmt.Errorf("md: %s is not a book feed", f.Key())
	}
	tick := f.Info.Filters[symbol.PriceTick]
	if _, err := book.New(1, tick); err != nil {
		return nil, fmt.Errorf("md: %s has price tick %v", f.Ticker, tick)
	}
	return &Book{l: l, f: f, tick: tick}, nil
}

// Synced reports whether there has been a Reset since the last Lost.
func (b *Book) Synced() bool { return b.ob != nil }

// Reset publishes a whole book, with reset set. The first message of a connection has to be one, and so does the first
// after a resync. It reports false when the Link does not serve the feed.
func (b *Book) Reset(exchTsNs int64, bids, asks []book.Level) bool {
	ob, err := book.New(book.DefaultN, b.tick)
	if err != nil {
		return false
	}
	ob.Apply(bids, asks)
	if !b.l.Send(b.f, delta(exchTsNs, true, BookLevels(ob, true), BookLevels(ob, false))) {
		return false
	}
	b.ob = ob
	b.l.SetBook(b.f, ob, exchTsNs)
	return true
}

// Apply publishes one increment as it is: a level maps to its new quantity, and 0 deletes it. It reports false when
// the book is not in sync or the Link does not serve the feed.
func (b *Book) Apply(exchTsNs int64, bids, asks []book.Level) bool {
	if b.ob == nil || !b.l.Send(b.f, delta(exchTsNs, false, protoLevels(bids), protoLevels(asks))) {
		return false
	}
	b.ob.Apply(bids, asks)
	b.l.SetBook(b.f, b.ob, exchTsNs)
	return true
}

// Lost drops the book: an update was missed. md.view answers not_synced until the next Reset.
func (b *Book) Lost() {
	b.ob = nil
	b.l.p.ClearBook(b.f)
}

// OrderBook is the local book, to verify a checksum with. It is nil when the book is not in sync.
func (b *Book) OrderBook() *book.OrderBook { return b.ob }

func delta(ts int64, reset bool, bids, asks []*mdv1.Level) *mdv1.FeedEvent {
	return Event(&mdv1.OrderBookDelta{Meta: &mdv1.Meta{ExchTsNs: ts}, Bids: bids, Asks: asks, Reset_: reset})
}

func protoLevels(ls []book.Level) []*mdv1.Level {
	out := make([]*mdv1.Level, len(ls))
	for i, l := range ls {
		out[i] = &mdv1.Level{Price: l.Price, Qty: l.Size}
	}
	return out
}

// Event wraps one md.v1 event for Link.Send. Numbers follow PROTOCOL §13.5: quantities are contracts times
// contract_size, and a field the venue did not send is left unset. It is nil for a type that is not an event.
func Event(m any) *mdv1.FeedEvent {
	switch e := m.(type) {
	case *mdv1.Trade:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_Trade{Trade: e}}
	case *mdv1.AggTrade:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_AggTrade{AggTrade: e}}
	case *mdv1.BestQuote:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_BestQuote{BestQuote: e}}
	case *mdv1.OrderBookDelta:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_OrderBookDelta{OrderBookDelta: e}}
	case *mdv1.Kline:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_Kline{Kline: e}}
	case *mdv1.Ticker:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_Ticker{Ticker: e}}
	case *mdv1.Liquidation:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_Liquidation{Liquidation: e}}
	case *mdv1.FundingRate:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_FundingRate{FundingRate: e}}
	case *mdv1.OpenInterest:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_OpenInterest{OpenInterest: e}}
	case *mdv1.Greeks:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_Greeks{Greeks: e}}
	case *mdv1.MarkPrice:
		return &mdv1.FeedEvent{Event: &mdv1.FeedEvent_MarkPrice{MarkPrice: e}}
	}
	return nil
}
