package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"example.com/binance-sbe/sbe"
	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/sdk/book"
	"github.com/BullionBear/mftiko/sdk/md"
)

// source is the md.Source.
type source struct {
	p               params
	key             string
	log             zerolog.Logger
	maxAge, overlap time.Duration
}

var kinds = map[string]sbe.Kind{"trade": sbe.Trades, "bestquote": sbe.BestQuote, md.TopicBook: sbe.DepthDiff}

func (s *source) Accept(f md.Feed) error {
	kind, ok := kinds[f.Topic]
	switch {
	case !ok:
		return errors.New("unsupported: this source has trade, bestquote and orderbook_delta")
	case f.Info.Ticker.Venue != "Binance" || f.Info.Ticker.Category != symbol.Spot:
		return errors.New("unsupported: this source is Binance spot only")
	case f.Info.ExchTicker == "":
		return errors.New("the instrument has no exch_ticker")
	case kind == sbe.DepthDiff && f.Info.Filters[symbol.PriceTick] <= 0:
		return errors.New("the instrument has no price tick")
	}
	return nil
}

func (s *source) Run(ctx context.Context, w *md.Worker) error {
	return newEngine(s, w).run(ctx)
}

func newEngine(s *source, w worker) *engine {
	return &engine{src: s, w: w, log: s.log, rest: newREST(s.p.RESTURL, s.p.Depth), streams: map[id]*stream{}}
}

// id is one stream of the venue: a message kind, and the symbol in upper case.
type id struct {
	kind   sbe.Kind
	symbol string
}

func idOf(f md.Feed) id { return id{kinds[f.Topic], strings.ToUpper(f.Info.ExchTicker)} }

func (i id) name() string {
	return strings.ToLower(i.symbol) + map[sbe.Kind]string{sbe.Trades: "@trade", sbe.BestQuote: "@bestBidAsk", sbe.DepthDiff: "@depth"}[i.kind]
}

// maxHeld bounds the events kept while a feed waits for a depth snapshot, or for the other connection to line up.
const maxHeld = 20000

// dedupFor is how long after a change of connection the events that were already published are looked for. It is
// bounded so that ids that started over at the venue cannot silence a feed.
const dedupFor = 10 * time.Second

// stream is one feed. Exactly one connection, its owner, publishes it.
type stream struct {
	id    id
	feed  md.Feed
	owner *conn  // nil: nobody yet
	epoch uint64 // the highest conn_epoch that has owned it: it never goes back

	last int64 // the last id published, or in the book
	ts   int64 // its exchange time
	// After a change of owner, events up to skipTo were published by the last one.
	skipTo    int64
	skipUntil time.Time
	restarted bool // the next trade need not follow last: a connection was lost in between

	// next has the feed too, and will take it over. held is what it has sent so far.
	next *conn
	held []*sbe.Event

	// orderbook_delta only. The book is in sync, or waits for the snapshot numbered gen with buf behind it.
	book *md.Book
	buf  []*sbe.Event
	gen  int
}

// worker is what the engine uses of md.Worker.
type worker interface {
	Dial() (*md.Link, error)
	Feeds() []md.Feed
	Changed() <-chan struct{}
}

// engine is the state of the worker. Connections call it from their own goroutines, one event at a time.
type engine struct {
	src  *source
	w    worker
	log  zerolog.Logger
	rest *rest

	mu      sync.Mutex
	streams map[id]*stream
	newest  *conn // where new streams are subscribed
}

// ---------- connections ----------

type dialed struct {
	c     *conn
	fatal bool
	err   error
}

type ended struct {
	c   *conn
	err error
}

// run keeps one connection, and a second one while the first is being replaced.
func (e *engine) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()

	dials, ends := make(chan dialed, 1), make(chan ended)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	var (
		cur, next *conn
		dialing   bool
		wait      time.Duration
		notBefore time.Time
	)
	start := func(c *conn) {
		e.mu.Lock()
		e.newest = c
		e.mu.Unlock()
		wg.Go(func() { e.write(c) })
		wg.Go(func() {
			err := e.read(c)
			c.stop()
			c.ws.CloseNow() //nolint:errcheck // it has ended
			select {
			case ends <- ended{c, err}:
			case <-ctx.Done():
			}
		})
		notify(c.kick)
	}
	for {
		if !dialing && next == nil && (cur == nil || e.isRetired(cur)) && !time.Now().Before(notBefore) {
			dialing = true
			wg.Go(func() {
				c, fatal, err := e.dial(ctx)
				dials <- dialed{c, fatal, err}
			})
		}
		select {
		case <-ctx.Done():
			return nil
		case <-e.w.Changed():
			e.sync()
		case d := <-dials:
			dialing = false
			switch {
			case d.fatal:
				return d.err
			case d.err != nil:
				if ctx.Err() != nil {
					return nil
				}
				wait = md.Backoff(wait, false, 0, 0)
				notBefore = time.Now().Add(wait)
				e.log.Warn().Err(d.err).Dur("retry_in", wait).Msg("dial")
				continue
			case cur == nil:
				cur = d.c
			default:
				next = d.c
			}
			e.log.Info().Uint64("conn_epoch", d.c.link.Epoch()).Bool("replacement", next != nil).Msg("connected")
			start(d.c)
		case x := <-ends:
			if x.c != cur && x.c != next {
				continue // replaced before
			}
			// Dialing at once is for a connection that worked. The venue bans an address that keeps coming back.
			steady := time.Since(x.c.born) >= steadyAfter
			wait = md.Backoff(wait, steady, 0, 0)
			notBefore = time.Now().Add(wait)
			e.log.Warn().Err(e.why(x)).Uint64("conn_epoch", x.c.link.Epoch()).Msg("connection ended")
			switch {
			case x.c == next:
				e.abandon(next, cur)
				next = nil
			case x.c == cur && next != nil:
				e.replace(cur, next, false)
				cur, next = next, nil
			case x.c == cur:
				e.orphan(cur)
				cur = nil
			}
		case now := <-tick.C:
			for _, c := range []*conn{cur, next} {
				if c != nil {
					e.watch(c, now)
				}
			}
			if next != nil && e.canReplace(cur, next, now) {
				e.replace(cur, next, true)
				cur.stop()
				cur, next = next, nil
				wait, notBefore = 0, time.Time{}
			}
		}
	}
}

// why is the reason a connection ended: this worker's own, when it had one.
func (e *engine) why(x ended) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if x.c.closeErr != nil {
		return x.c.closeErr
	}
	return x.err
}

// watch ends a connection that has gone silent or does not answer, and retires one that is old.
func (e *engine) watch(c *conn, now time.Time) {
	if now.Sub(c.born) >= e.src.maxAge {
		e.retire(c, time.Time{}, "max_age_s")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if c.closeErr != nil {
		return
	}
	if now.UnixNano()-c.seen.Load() > int64(idleTimeout) {
		c.closeErr = errors.New("nothing received, not even a ping")
	}
	for _, r := range c.reqs {
		if now.Sub(r.at) > ackTimeout {
			c.closeErr = errors.New("the venue did not answer a request")
		}
	}
	if c.closeErr != nil {
		c.stop()
	}
}

// retire asks for a replacement. at is when the venue will close the connection, if it said so.
func (e *engine) retire(c *conn, at time.Time, why string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !at.IsZero() && at.Unix() > 0 {
		c.goesAt = at
	}
	if !c.retired {
		c.retired = true
		e.log.Info().Uint64("conn_epoch", c.link.Epoch()).Str("why", why).Msg("replacing the connection")
	}
}

func (e *engine) isRetired(c *conn) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return c.retired
}

// canReplace: every feed has moved to next, or those that are left have had their time.
func (e *engine) canReplace(cur, next *conn, now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if next.settled.IsZero() {
		return false
	}
	left := false
	for _, s := range e.streams {
		left = left || s.owner == cur
	}
	until := next.settled.Add(e.src.overlap)
	if !cur.goesAt.IsZero() && cur.goesAt.Add(-time.Second).Before(until) {
		until = cur.goesAt.Add(-time.Second)
	}
	return !left || !now.Before(until)
}

// replace gives next every feed that cur still has, and ends cur's Link. planned: cur is still connected.
//
// A feed whose events line up moves before the Link goes down, and its tape has no gap. While cur is connected, so does
// a quiet one, since neither connection had anything to say, and a quote, since each one is the whole state. The others
// may have missed something, so they move afterwards, which records the gap.
func (e *engine) replace(cur, next *conn, planned bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	var rest []*stream
	for _, s := range e.streams {
		switch {
		case s.owner != cur:
		case s.linedUp(), planned && next.subs[s.id] && (len(s.held) == 0 || s.id.kind == sbe.BestQuote):
			e.move(s, next, true)
		default:
			rest = append(rest, s)
		}
	}
	cur.link.Down()
	for _, s := range rest {
		s.restarted = true
		if next.subs[s.id] {
			e.move(s, next, false)
		} else {
			s.release()
		}
	}
	e.log.Info().Uint64("conn_epoch", next.link.Epoch()).Int("with_gap", len(rest)).Msg("connection replaced")
}

// abandon forgets a replacement that ended before it had taken everything over. cur is still retired, so another
// one follows, and that one serves the feeds that had moved already: they cannot go back to cur's conn_epoch.
func (e *engine) abandon(next, cur *conn) {
	e.orphan(next)
	e.mu.Lock()
	defer e.mu.Unlock()
	e.newest = cur
	notify(cur.kick)
}

// orphan ends a connection that has no replacement.
func (e *engine) orphan(c *conn) {
	c.link.Down()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.newest == c {
		e.newest = nil
	}
	for _, s := range e.streams {
		if s.next == c {
			s.next, s.held = nil, nil
		}
		if s.owner == c {
			s.restarted = true
			s.release()
		}
	}
}

// release leaves the feed without an owner. A snapshot that is under way is not for it any more.
func (s *stream) release() {
	s.owner, s.next, s.held, s.buf = nil, nil, nil, nil
	s.gen++
}

// ---------- subscriptions ----------

// sync takes the Worker's list.
func (e *engine) sync() {
	want := map[id]md.Feed{}
	for _, f := range e.w.Feeds() {
		want[idOf(f)] = f
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for k, s := range e.streams {
		f, ok := want[k]
		if !ok || f.Key() != s.feed.Key() {
			s.release()
			delete(e.streams, k)
			continue
		}
		regrid := s.book != nil && f.Info.Filters[symbol.PriceTick] != s.feed.Info.Filters[symbol.PriceTick]
		s.feed = f
		if regrid && s.owner != nil {
			e.newBook(s)
		}
	}
	for k, f := range want {
		if e.streams[k] == nil {
			e.streams[k] = &stream{id: k, feed: f}
		}
	}
	if e.newest != nil {
		e.adopt(e.newest)
		notify(e.newest.kick)
	}
}

// adopt makes c the owner of every feed that it is subscribed to and nobody publishes, and tells the Worker what c
// serves. It says so again for the feeds c had before: one that was halted and resumed waits to hear it.
func (e *engine) adopt(c *conn) {
	var took, have []md.Feed
	for k, s := range e.streams {
		if !c.subs[k] {
			continue
		}
		if s.owner == nil && s.epoch <= c.link.Epoch() {
			took = append(took, s.feed)
			s.owner, s.epoch = c, c.link.Epoch()
			s.skip()
		}
		if s.owner == c {
			have = append(have, s.feed)
		}
	}
	if len(took) > 0 {
		c.link.Take(took...) // the tapes' gap, if there is one, ends here and not at the next event
	}
	for _, f := range took {
		if s := e.streams[idOf(f)]; s.id.kind == sbe.DepthDiff {
			e.newBook(s)
		}
	}
	if len(have) > 0 {
		c.link.Subscribed(have...)
	}
}

// skip has the events up to the last one published recognized when they come again, on another connection.
func (s *stream) skip() { s.skipTo, s.skipUntil = s.last, time.Now().Add(dedupFor) }

// request is the next frame to send, or nil. It also records it.
func (e *engine) request(c *conn) []byte {
	e.mu.Lock()
	defer e.mu.Unlock()
	if c != e.newest {
		return nil // it is being replaced: it keeps what it has
	}
	var gone, add []id
	for k := range c.subs {
		if e.streams[k] == nil {
			gone = append(gone, k)
		}
	}
	for k, s := range e.streams {
		if _, ok := c.subs[k]; ok || c.refused[k] {
			continue
		}
		if len(gone) == 0 && len(c.subs)+len(add) >= maxStreams {
			c.refused[k] = true
			go c.link.Refuse(s.feed, "one connection of this source carries 1024 feeds, and they are taken")
			continue
		}
		add = append(add, k)
	}
	r, method := request{add: true, ids: add, at: time.Now()}, "SUBSCRIBE"
	if len(gone) > 0 { // first, to make room
		r, method = request{ids: gone, at: time.Now()}, "UNSUBSCRIBE"
	}
	if len(r.ids) == 0 {
		e.settle(c)
		return nil
	}
	slices.SortFunc(r.ids, func(a, b id) int { return strings.Compare(a.name(), b.name()) })
	r.ids = r.ids[:min(len(r.ids), perRequest)]
	names := make([]string, len(r.ids))
	for i, k := range r.ids {
		names[i] = k.name()
		if r.add {
			c.subs[k] = false
		} else {
			delete(c.subs, k)
		}
	}
	c.lastReq++
	c.reqs[c.lastReq] = r
	msg, err := json.Marshal(struct {
		Method string   `json:"method"`
		Params []string `json:"params"`
		ID     int      `json:"id"`
	}{method, names, c.lastReq})
	if err != nil {
		panic(err) // strings and an int
	}
	return msg
}

// accepted is the venue's answer to a request.
func (e *engine) accepted(c *conn, n int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r, ok := c.reqs[n]
	delete(c.reqs, n)
	if ok && r.add {
		for _, k := range r.ids {
			if _, asked := c.subs[k]; asked {
				c.subs[k] = true
			}
		}
		e.adopt(c)
	}
	e.settle(c)
}

// settle notes the moment when the connection had everything it was asked for.
func (e *engine) settle(c *conn) {
	if !c.settled.IsZero() || len(c.reqs) > 0 {
		return
	}
	for k := range e.streams {
		if !c.subs[k] && !c.refused[k] {
			return
		}
	}
	c.settled = time.Now()
}

func (e *engine) once(c *conn, msg string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !c.unknown[msg] {
		c.unknown[msg] = true
		e.log.Warn().Msg(msg)
	}
}

// ---------- events ----------

// event is one decoded message of c. It is lent.
func (e *engine) event(c *conn, ev *sbe.Event) {
	if ev.Kind == sbe.Trades && len(ev.Trades) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.streams[id{ev.Kind, string(ev.Symbol)}]
	if s == nil {
		if s = e.streams[id{ev.Kind, strings.ToUpper(string(ev.Symbol))}]; s == nil {
			return // unsubscribed a moment ago
		}
	}
	switch {
	case !c.subs[s.id] || s.owner == nil:
		return // from before its subscription was accepted, or its owner is gone and c is older
	case s.owner == c:
		e.publish(s, ev)
	case c.link.Epoch() > s.epoch:
		s.next = c
		s.held = hold(s.held, ev)
	default:
		return // the replaced connection still talks
	}
	switch {
	case s.next == nil:
	case s.linedUp():
		e.move(s, s.next, true)
	case s.book != nil && !s.book.Synced(): // nothing to line up with: the new connection syncs it
		e.move(s, s.next, false)
	}
}

func hold(q []*sbe.Event, ev *sbe.Event) []*sbe.Event {
	if len(q) >= maxHeld {
		q = nil
	}
	return append(q, ev.Clone())
}

// linedUp reports whether the owner has published everything from before the first event that next has sent. Then
// what next has held goes on exactly where the owner is.
func (s *stream) linedUp() bool { return len(s.held) > 0 && s.held[0].First <= s.last+1 }

// move makes c, the newer connection, the publisher of a feed, and publishes what it has held. gapless: that goes on
// where the last owner stopped.
func (e *engine) move(s *stream, c *conn, gapless bool) {
	held, old := s.held, s.book
	c.link.Take(s.feed)
	s.owner, s.epoch, s.next, s.held = c, c.link.Epoch(), nil, nil
	s.skip()
	if s.id.kind == sbe.DepthDiff && !(gapless && e.copyBook(s, old)) {
		e.newBook(s)
	}
	for _, ev := range held {
		e.publish(s, ev)
	}
}

// publish sends an event of the owner.
func (e *engine) publish(s *stream, ev *sbe.Event) {
	if s.id.kind == sbe.DepthDiff {
		e.diff(s, ev)
		return
	}
	if s.skipTo != 0 && (ev.First > s.skipTo || time.Now().After(s.skipUntil)) {
		s.skipTo = 0
	}
	meta := &mdv1.Meta{ExchTsNs: ev.TsNs}
	if s.id.kind == sbe.BestQuote {
		if ev.Last <= s.skipTo {
			return
		}
		s.owner.link.Send(s.feed, md.Event(&mdv1.BestQuote{Meta: meta, Bid: ev.Bid, BidQty: ev.BidQty, Ask: ev.Ask, AskQty: ev.AskQty}))
		s.last = ev.Last
		return
	}
	for _, t := range ev.Trades {
		if t.ID <= s.skipTo {
			continue
		}
		if s.last != 0 && t.ID != s.last+1 && !s.restarted {
			e.log.Warn().Str("feed", s.feed.Key()).Int64("after", s.last).Int64("trade_id", t.ID).Msg("trade ids are not consecutive")
		}
		side := commonv1.Side_SIDE_BUY // the taker's
		if t.BuyerMaker {
			side = commonv1.Side_SIDE_SELL
		}
		s.owner.link.Send(s.feed, md.Event(&mdv1.Trade{Meta: meta, TradeId: strconv.FormatInt(t.ID, 10), Price: t.Price, Qty: t.Qty, Side: side}))
		s.last, s.restarted = t.ID, false
	}
}

// ---------- the book ----------

// diff applies the venue's rules for a local order book: an update the book already has is skipped, one that leaves a
// hole starts the book over.
func (e *engine) diff(s *stream, ev *sbe.Event) {
	switch {
	case s.book == nil:
	case !s.book.Synced():
		s.buf = hold(s.buf, ev)
	case ev.Last <= s.last:
	case ev.First > s.last+1:
		e.log.Warn().Str("feed", s.feed.Key()).Int64("after", s.last).Int64("first", ev.First).Msg("depth updates are missing")
		s.book.Lost()
		e.resync(s)
		s.buf = hold(s.buf, ev)
	case s.book.Apply(ev.TsNs, ev.Bids, ev.Asks):
		s.last, s.ts = ev.Last, ev.TsNs
	default: // not sent, because the instrument is halted just now: the subscribers' books lack it
		s.book.Lost()
		e.resync(s)
	}
}

// newBook starts a book on the owner, from a snapshot.
func (e *engine) newBook(s *stream) {
	b, err := s.owner.link.Book(s.feed)
	if err != nil { // Accept has checked the price tick
		e.log.Error().Err(err).Str("feed", s.feed.Key()).Msg("book")
		s.book = nil
		return
	}
	s.book = b
	b.Lost()
	e.resync(s)
}

// copyBook starts the owner's book from the one of the connection before it, at the same update id.
func (e *engine) copyBook(s *stream, old *md.Book) bool {
	if old == nil || !old.Synced() {
		return false
	}
	b, err := s.owner.link.Book(s.feed)
	if err != nil {
		return false
	}
	ob := old.OrderBook()
	if !b.Reset(s.ts, levels(ob, ob.Bids(ob.Window())), levels(ob, ob.Asks(ob.Window()))) {
		return false
	}
	s.book, s.buf = b, nil
	s.gen++
	return true
}

func levels(ob *book.OrderBook, it book.Iter) []book.Level {
	var out []book.Level
	for {
		tick, qty, ok := it.Next()
		if !ok {
			return out
		}
		out = append(out, book.Level{Price: ob.Price(tick), Size: qty})
	}
}

// resync gets a snapshot for the owner's book. Updates wait in buf until it is there.
func (e *engine) resync(s *stream) {
	s.buf = nil
	s.gen++
	go e.snapshot(s, s.owner, s.gen, s.feed.Info.ExchTicker)
}

func (e *engine) snapshot(s *stream, c *conn, gen int, symbol string) {
	var wait time.Duration
	for sleep(c.ctx, wait) {
		snap, err := e.rest.get(c.ctx, symbol)
		if c.ctx.Err() != nil {
			return
		}
		e.mu.Lock()
		if s.gen != gen {
			e.mu.Unlock()
			return
		}
		if err == nil && e.seed(s, snap) {
			e.mu.Unlock()
			return
		}
		e.mu.Unlock()
		if err == nil {
			wait = 500 * time.Millisecond
			continue
		}
		wait = md.Backoff(wait, false, 0, 0)
		e.log.Warn().Err(err).Dur("retry_in", wait).Msg("depth snapshot")
	}
}

// seed puts the snapshot under the updates that waited for it. It reports false when another one is needed: this one
// is older than the first of them, because the REST side lags, or the feed is not served just now.
func (e *engine) seed(s *stream, snap *snapshot) bool {
	if len(s.buf) > 0 && s.buf[0].First > snap.last+1 {
		return false
	}
	if !s.book.Reset(0, snap.bids, snap.asks) { // the venue gives a snapshot no time
		return false
	}
	buf := s.buf
	s.buf = nil
	s.gen++
	s.last, s.ts = snap.last, 0
	for _, ev := range buf {
		e.diff(s, ev)
	}
	return true
}
