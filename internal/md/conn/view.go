package conn

import (
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/sdk/md"
)

func bookTopic(topic string) bool { return topic == string(exchange.TopicOrderBookDelta) }

func (f feed) out() md.Feed { return md.Feed{Topic: f.topic, Ticker: f.ticker, UID: f.uid} }

// noteBook is what md.view answers for the channel's book feeds from now on: the in-window book, as of the
// orderbook_delta just sent, because that is the increment a subscriber folds (E04-D041, E04-D053).
func (c *Conn) noteBook(ch string, sh *shelf, exchTs int64) {
	if c.live == nil || sh == nil || sh.book == nil {
		return
	}
	for _, f := range c.wanted[ch] {
		if bookTopic(f.topic) {
			c.live.out.SetBook(f.out(), sh.book, exchTs)
		}
	}
}

// noteNewBooks answers a book feed that joined a channel whose book is already in sync. The caller holds c.mu.
func (c *Conn) noteNewBooks() {
	if c.live == nil {
		return
	}
	for ch, sh := range c.live.books {
		if sh.book == nil || sh.stalled {
			continue
		}
		for _, f := range c.wanted[ch] {
			if bookTopic(f.topic) && !c.live.out.HasBook(f.out()) {
				c.live.out.SetBook(f.out(), sh.book, 0)
			}
		}
	}
}

// clearBook makes md.view answer not_synced until the book is in sync again.
func (c *Conn) clearBook(ch string) {
	for _, f := range c.wanted[ch] {
		if bookTopic(f.topic) {
			c.out.ClearBook(f.out())
		}
	}
}
