package md

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/envelope"
	"github.com/BullionBear/mftiko/sdk/book"
)

// TopicBook is the one book topic. Its feeds need a Book, or SetBook: md.view answers from there.
const TopicBook = "orderbook_delta"

// Feed is one feed: topic.UniversalTicker, and the instrument it is about.
type Feed struct {
	Topic, Ticker string
	UID           uint32
	// Info is SYM's row. A Worker sets it; a Publisher does not read it.
	Info *symbol.Info
}

// Key is the feed as the platform writes it, topic.UniversalTicker. A key that is not one, which can only be rejected,
// is held whole in Topic.
func (f Feed) Key() string {
	if f.Ticker == "" {
		return f.Topic
	}
	return f.Topic + "." + f.Ticker
}

// Status is one feed's line in the Report.
type Status struct {
	Feed
	State  mdctlv1.FeedState
	Reason string // why it is not SUBSCRIBED
	// Open: the worker serves the feed, or is trying to. From then on it has a tape or a book and answers md.view,
	// until it leaves the list or is REJECTED. A feed that is only waiting for its instrument is not open.
	Open bool
}

// TapeLimits bound the tapes. Zero is the default of each: 10 minutes, 100000 events a feed, 256 MiB in all.
type TapeLimits struct {
	Window    time.Duration
	MaxEvents int
	Budget    int64 // chunks, slots and their index, not only message bytes
}

// PublisherConfig is what a Publisher is built with.
type PublisherConfig struct {
	FeedPrefix, ViewPrefix string // InitPayload.feed_prefix and view_prefix, without a trailing dot
	Epoch                  uint64 // InitPayload.conn_epoch: the last number used
	// Publish sends one message. It is called with the Publisher locked, so it must not block or call back.
	Publish func(subject string, msg []byte) error
	// Subscribe registers one md.view responder and returns what removes it. Nil serves no md.view.
	Subscribe func(subject string, handler func(reply string, req []byte)) (stop func(), err error)
	// Report sends one mdctl.Report. Nil reports nothing.
	Report func(*mdctlv1.Report) error
	Bus    *Bus             // nil leaves Report.bus_up out
	Now    func() time.Time // md_ts_ns; nil is time.Now
	Tape   TapeLimits
	Log    *zerolog.Logger
}

// Publisher is everything between a decoded event and the platform (PROTOCOL §13.4–§13.7): conn_epoch, seq, the
// envelope, the UID, the tapes, the book snapshots, md.view and the Report. It is safe for concurrent use.
//
// The built-in worker runs on it too. A worker written with Config and Source gets one from Worker and rarely needs
// more than its Link.
type Publisher struct {
	feedPrefix, viewPrefix string
	pub                    func(string, []byte) error
	subscribe              func(string, func(string, []byte)) (func(), error)
	report                 func(*mdctlv1.Report) error
	now                    func() time.Time
	log                    zerolog.Logger
	bus                    *Bus
	window                 int64
	maxEvents              int

	mu sync.Mutex
	// epoch is the highest number a connection that came up has used, or Config's. announced is the highest one
	// reported for a dial: a Report sent while that dial is under way must not replace it with an older number.
	epoch, announced uint64
	dialing          []*Link
	live             []*Link // in the order they came up
	wasDown          bool    // a connection ended and none is up
	status           map[string]Status
	dirty            bool // a Report is due
	busSet, busUp    bool
	arena            *tapeArena
	views            map[string]*viewFeed

	reportMu sync.Mutex // one Report at a time, newest last
	viewMu   sync.Mutex
	viewStop map[string]*viewSub
}

// NewPublisher builds a Publisher. It does no I/O.
func NewPublisher(cfg PublisherConfig) *Publisher {
	p := &Publisher{
		feedPrefix: cfg.FeedPrefix, viewPrefix: cfg.ViewPrefix, pub: cfg.Publish, subscribe: cfg.Subscribe,
		report: cfg.Report, now: cfg.Now, bus: cfg.Bus, epoch: cfg.Epoch, log: zerolog.Nop(),
		window: int64(cfg.Tape.Window), maxEvents: cfg.Tape.MaxEvents,
		status: map[string]Status{}, views: map[string]*viewFeed{}, viewStop: map[string]*viewSub{},
	}
	if cfg.Log != nil {
		p.log = *cfg.Log
	}
	if p.now == nil {
		p.now = time.Now
	}
	if p.window <= 0 {
		p.window = defaultTapeWindow
	}
	if p.maxEvents <= 0 {
		p.maxEvents = defaultTapeMaxEvents
	}
	budget := cfg.Tape.Budget
	if budget <= 0 {
		budget = defaultTapeBudget
	}
	p.arena = newTapeArena(budget)
	return p
}

// Epoch is the conn_epoch of the newest connection that came up, or Config's before the first.
func (p *Publisher) Epoch() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch
}

// ---------- connections ----------

// Link is one connection to the source, and the conn_epoch that names it. A worker may have several.
type Link struct {
	p     *Publisher
	w     *Worker // nil for a Publisher used by itself
	epoch uint64
	up    bool
	was   bool              // it has been up
	done  bool              // Down was called
	seq   map[string]uint64 // by feed key: the last one handed out
	mdTs  map[string]int64  // md_ts_ns of that message
}

// Dial takes the next conn_epoch and reports it, before the caller dials: whoever reads a message of the new
// connection already knows its number (PROTOCOL §13.4). End every Link with Down. One that never came up gives its
// number back, so the next Dial reports the same one.
//
// An error means that the shim did not take the Report. It is final: do not dial.
func (p *Publisher) Dial() (*Link, error) {
	p.reportMu.Lock()
	defer p.reportMu.Unlock()
	p.mu.Lock()
	n := p.epoch + 1
	for slices.ContainsFunc(p.dialing, func(l *Link) bool { return l.epoch == n }) {
		n++
	}
	l := &Link{p: p, epoch: n, seq: map[string]uint64{}, mdTs: map[string]int64{}}
	p.dialing = append(p.dialing, l)
	p.announced = max(p.announced, n)
	state := mdctlv1.ConnState_CONN_STATE_CONNECTING
	if len(p.live) > 0 {
		state = mdctlv1.ConnState_CONN_STATE_LIVE
	}
	rep := p.snapshot(state)
	p.dirty = false
	p.mu.Unlock()
	if p.report == nil {
		return l, nil
	}
	if err := p.report(rep); err != nil {
		l.Down()
		return nil, fmt.Errorf("md: report conn_epoch %d: %w", n, err)
	}
	return l, nil
}

// Epoch is the Link's conn_epoch.
func (l *Link) Epoch() uint64 { return l.epoch }

// Up says that the connection is established. It takes over every open feed that no other Link serves, and their
// tapes record the time without a connection as a gap.
func (l *Link) Up() {
	p := l.p
	p.mu.Lock()
	defer p.mu.Unlock()
	if l.up || l.done {
		return
	}
	l.up, l.was = true, true
	p.dialing = slices.DeleteFunc(p.dialing, func(o *Link) bool { return o == l })
	p.live = append(p.live, l)
	p.epoch = max(p.epoch, l.epoch)
	p.wasDown = false
	for _, v := range p.views {
		if v.link == nil && v.last <= l.epoch {
			p.attach(v, l)
		}
	}
}

// Down says that the connection is gone, or never came up. Its feeds have no Link until another one takes them:
// their tapes stay, their books do not.
func (l *Link) Down() {
	p := l.p
	p.mu.Lock()
	was := l.up
	l.up, l.done = false, true
	p.dialing = slices.DeleteFunc(p.dialing, func(o *Link) bool { return o == l })
	if was {
		p.live = slices.DeleteFunc(p.live, func(o *Link) bool { return o == l })
		p.wasDown = len(p.live) == 0
		now := p.now().UnixNano()
		for _, v := range p.views {
			if v.link != l {
				continue
			}
			v.link, v.downNs = nil, now
			if v.ring != nil {
				v.ring.markDown()
			}
			v.book.Store(nil)
		}
	}
	p.mu.Unlock()
	if was && l.w != nil {
		l.w.lost(l)
	}
}

// Take moves feeds to this Link from another one that still serves them, without a gap: replace a connection before
// it ends by subscribing on the new one first. From here on only this Link's events are published, with its conn_epoch
// and seq from 1, and a book has to start with a reset again. What the caller must see to is that nothing is missing
// or sent twice across the switch.
//
// It reports false when a feed cannot move: it is not open, or it already has events of a newer conn_epoch, which must
// not go back.
func (l *Link) Take(feeds ...Feed) bool {
	p := l.p
	p.mu.Lock()
	var took []Feed
	for _, f := range feeds {
		v := p.views[f.Key()]
		if !l.up || v == nil || v.last > l.epoch {
			continue
		}
		if v.link != l {
			v.book.Store(nil)
			p.attach(v, l)
		}
		took = append(took, f)
	}
	p.mu.Unlock()
	if l.w != nil {
		l.w.moved(l, took)
	}
	return len(took) == len(feeds)
}

// cameUp reports whether the connection was ever established.
func (l *Link) cameUp() bool {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	return l.was
}

// attach makes l the Link of v. The caller holds p.mu.
func (p *Publisher) attach(v *viewFeed, l *Link) {
	if v.ring != nil {
		if v.link == nil && v.ring.pendingDown {
			v.ring.appendGap(v.downNs, p.now().UnixNano(), l.epoch, p.window)
		}
		v.ring.setEmptyHead(l.epoch)
	}
	v.link = l
}

// Send publishes one event of f. It fills in ev.uid. It reports false when the event was dropped: the Link is not up,
// another Link has the feed or had it with a newer conn_epoch, or the feed is no longer one to serve. A Publisher used without a Worker sends a feed it
// was not told about, without a tape and without md.view.
//
// A publish error still consumes the seq: the subscriber sees a gap, not a silent hole.
func (l *Link) Send(f Feed, ev *mdv1.FeedEvent) bool {
	p := l.p
	key := f.Key()
	p.mu.Lock()
	defer p.mu.Unlock()
	if !l.up || ev == nil {
		return false
	}
	v := p.views[key]
	ev.Uid = f.UID
	if l.w != nil && (v == nil || !v.open) {
		return false
	}
	if v != nil {
		if v.link == nil && v.last <= l.epoch {
			p.attach(v, l)
		}
		if v.link != l {
			return false
		}
		if uid := v.uid.Load(); uid != 0 {
			ev.Uid = uid
		}
	}
	payload, err := proto.Marshal(ev)
	if err != nil {
		p.log.Warn().Err(err).Str("feed", key).Msg("marshal")
		return false
	}
	l.seq[key]++
	seq, now := l.seq[key], p.now().UnixNano()
	l.mdTs[key] = now
	msg := envelope.Append(nil, now, l.epoch, seq, payload)
	if v != nil {
		v.last = l.epoch
		if v.ring != nil {
			// Before the publish, under the same lock: the newest event of a page is never past its head (E04-D037).
			v.ring.appendEvent(l.epoch, seq, now, msg, p.window)
		}
	}
	if err := p.pub(p.feedPrefix+"."+key, msg); err != nil {
		p.log.Warn().Err(err).Str("feed", key).Uint64("seq", seq).Msg("publish")
	}
	return true
}

// SetBook is what md.view answers for f from now on: the window of ob, as of the last orderbook_delta sent. It copies
// ob. Call it after Send, for every increment.
func (l *Link) SetBook(f Feed, ob *book.OrderBook, exchTsNs int64) {
	p := l.p
	key := f.Key()
	p.mu.Lock()
	defer p.mu.Unlock()
	v := p.views[key]
	if v == nil || v.link != l || !l.up || l.seq[key] == 0 || f.Topic != TopicBook {
		return
	}
	v.book.Store(&bookSnap{
		bids: BookLevels(ob, true), asks: BookLevels(ob, false),
		epoch: l.epoch, seq: l.seq[key], mdTs: l.mdTs[key], exchTs: exchTsNs,
	})
}

// HasBook reports whether md.view has a book for f.
func (l *Link) HasBook(f Feed) bool {
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	v := l.p.views[f.Key()]
	return v != nil && v.book.Load() != nil
}

// ClearBook makes md.view answer not_synced until the next SetBook.
func (p *Publisher) ClearBook(f Feed) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if v := p.views[f.Key()]; v != nil {
		v.book.Store(nil)
	}
}

// BookLevels are one side of ob's window, best first.
func BookLevels(ob *book.OrderBook, bid bool) []*mdv1.Level {
	if ob == nil {
		return nil
	}
	it := ob.Asks(ob.Window())
	if bid {
		it = ob.Bids(ob.Window())
	}
	var out []*mdv1.Level
	for {
		tick, qty, ok := it.Next()
		if !ok {
			return out
		}
		out = append(out, &mdv1.Level{Price: ob.Price(tick), Qty: qty})
	}
}

// ---------- feeds and the Report ----------

// SetFeeds replaces the whole list. Call Flush after it, without holding a lock of your own that Publish, Report or a
// md.view handler could need.
func (p *Publisher) SetFeeds(list []Status) {
	p.mu.Lock()
	defer p.mu.Unlock()
	next := make(map[string]Status, len(list))
	for _, s := range list {
		next[s.Key()] = s
	}
	if len(next) != len(p.status) {
		p.dirty = true
	}
	for key, s := range next {
		if old, ok := p.status[key]; !ok || old.State != s.State || old.Reason != s.Reason {
			p.dirty = true
		}
		v := p.views[key]
		switch {
		case s.Open && v == nil:
			v = p.newView(key, s.Feed)
			p.views[key] = v
		case s.Open && s.UID != 0:
			v.uid.Store(s.UID) // relisted: the feed goes on with a new instrument (PROTOCOL §13.5)
		}
		if v != nil {
			v.open = s.Open
		}
	}
	p.status = next
	for key, v := range p.views {
		s, listed := next[key]
		if listed && (s.Open || s.State != mdctlv1.FeedState_FEED_STATE_REJECTED) {
			continue // a feed that went PENDING keeps its tape (E04-D048)
		}
		if v.ring != nil {
			p.arena.release(v.ring)
		}
		delete(p.views, key)
	}
}

// newView is the tape or book of a feed that has just opened. The caller holds p.mu.
func (p *Publisher) newView(key string, f Feed) *viewFeed {
	v := &viewFeed{key: key, topic: f.Topic}
	v.uid.Store(f.UID)
	if tapeTopic(f.Topic) {
		v.ring = p.arena.newRing(p.maxEvents, key)
	}
	switch {
	case len(p.live) > 0:
		p.attach(v, p.live[len(p.live)-1])
	case !p.wasDown && v.ring != nil:
		v.ring.setEmptyHead(p.epoch)
	}
	return v
}

// Flush makes the md.view subscriptions match the open feeds, then sends the Report if anything in it changed. It
// returns once a change made before the call has been reported.
func (p *Publisher) Flush() {
	p.bindViews()
	p.reportMu.Lock()
	defer p.reportMu.Unlock()
	for {
		p.mu.Lock()
		if !p.dirty || p.report == nil {
			p.dirty = false
			p.mu.Unlock()
			return
		}
		rep := p.snapshot(p.connState())
		p.dirty = false
		p.mu.Unlock()
		if err := p.report(rep); err != nil {
			p.log.Warn().Err(err).Msg("report")
			p.mu.Lock()
			p.dirty = true
			p.mu.Unlock()
			return
		}
	}
}

func (p *Publisher) connState() mdctlv1.ConnState {
	switch {
	case len(p.live) > 0:
		return mdctlv1.ConnState_CONN_STATE_LIVE
	case p.announced > p.epoch || p.epoch == 0:
		return mdctlv1.ConnState_CONN_STATE_CONNECTING
	default:
		return mdctlv1.ConnState_CONN_STATE_DOWN
	}
}

// snapshot is the Report, always complete. The caller holds p.mu.
func (p *Publisher) snapshot(state mdctlv1.ConnState) *mdctlv1.Report {
	rep := &mdctlv1.Report{ConnEpoch: max(p.epoch, p.announced), State: state}
	for key, s := range p.status {
		rep.Feeds = append(rep.Feeds, &mdctlv1.FeedStatus{Feed: key, State: s.State, Reason: s.Reason})
	}
	slices.SortFunc(rep.Feeds, func(a, b *mdctlv1.FeedStatus) int { return strings.Compare(a.Feed, b.Feed) })
	if p.busSet {
		up := p.busUp
		rep.BusUp = &up
	}
	return rep
}

// Close removes the md.view subscriptions.
func (p *Publisher) Close() {
	p.viewMu.Lock()
	defer p.viewMu.Unlock()
	for key, sub := range p.viewStop {
		sub.stop()
		delete(p.viewStop, key)
	}
}

// ---------- md.view ----------

// viewFeed is one md.view responder. ring is set for a tape topic; book holds a value only for TopicBook. The handler
// reads both without a lock: a page must not stall a publish, nor wait for one (E04-D050).
type viewFeed struct {
	key, topic string
	uid        atomic.Uint32
	ring       *tapeRing
	book       atomic.Pointer[bookSnap]

	// The rest is the Publisher's, under its lock.
	link   *Link  // who serves it; nil while nobody does
	downNs int64  // when the last one went down
	last   uint64 // the newest conn_epoch it has an event of
	open   bool   // Status.Open, as of the last SetFeeds
}

// viewSub is one md.view subscription and the feed it captured.
type viewSub struct {
	stop func()
	feed *viewFeed
}

// bookSnap is the window as of one message (E04-D041). It is replaced, never changed.
type bookSnap struct {
	bids, asks   []*mdv1.Level
	epoch, seq   uint64
	mdTs, exchTs int64
}

// bindViews does not hold p.mu while it subscribes: a NATS flush must not stall an event (E04-D048).
func (p *Publisher) bindViews() {
	if p.subscribe == nil {
		return
	}
	p.viewMu.Lock()
	defer p.viewMu.Unlock()
	p.mu.Lock()
	want := make(map[string]*viewFeed, len(p.views))
	for k, v := range p.views {
		want[k] = v
	}
	p.mu.Unlock()
	for key, sub := range p.viewStop {
		if want[key] != sub.feed {
			sub.stop()
			delete(p.viewStop, key)
		}
	}
	for key, v := range want {
		if _, ok := p.viewStop[key]; ok {
			continue
		}
		subject := p.viewPrefix + "." + key
		stop, err := p.subscribe(subject, func(reply string, req []byte) { p.answer(v, reply, req) })
		if err != nil {
			p.log.Warn().Err(err).Str("subject", subject).Msg("md.view")
			continue
		}
		p.viewStop[key] = &viewSub{stop: stop, feed: v}
	}
}

func (p *Publisher) answer(v *viewFeed, reply string, req []byte) {
	if reply == "" {
		return
	}
	var out []byte
	switch {
	case v.ring != nil:
		out = tapeReply(v.ring, req)
	case v.topic == TopicBook:
		out = bookReply(v.book.Load(), v.uid.Load())
	default:
		out = viewError("unsupported")
	}
	if err := p.pub(reply, out); err != nil {
		p.log.Warn().Err(err).Str("feed", v.key).Msg("md.view")
	}
}

func tapeReply(r *tapeRing, req []byte) []byte {
	in := &mdv1.ViewRequest{}
	if err := proto.Unmarshal(req, in); err != nil {
		return viewError("invalid")
	}
	limit := in.GetLimit()
	if limit == 0 {
		limit = defaultTapeLimit
	} else if limit > maxTapeLimit {
		return viewError("invalid")
	}
	return r.page(in.GetBefore(), in.GetSinceNs(), in.SinceNs != nil, int(limit))
}

func bookReply(snap *bookSnap, uid uint32) []byte {
	if snap == nil {
		return viewError("not_synced")
	}
	b, err := proto.Marshal(&mdv1.ViewReply{Result: &mdv1.ViewReply_Book{Book: &mdv1.BookSnapshot{
		Meta: &mdv1.Meta{ExchTsNs: snap.exchTs}, Bids: snap.bids, Asks: snap.asks,
		ConnEpoch: snap.epoch, Seq: snap.seq, MdTsNs: snap.mdTs, Uid: uid,
	}}})
	if err != nil {
		return viewError("invalid")
	}
	return b
}

func viewError(code string) []byte {
	b, _ := proto.Marshal(&mdv1.ViewReply{Error: code}) //nolint:errcheck // one string field
	return b
}
