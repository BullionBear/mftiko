//go:build unix

package conformance

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	mdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/md/v1"
	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/conform"
)

const relistStep = 1 << 20 // how much a relist adds to a UID

// ---------- mdctl ----------

func report(f conform.Frame) *mdctlv1.Report {
	r := f.GetReport()
	if r == nil || r.GetContract() != contract {
		return nil
	}
	m, err := conform.Decode[mdctlv1.Report](r.GetPayload())
	if err != nil {
		return nil
	}
	return m
}

// last is the worker's latest Report, which is a full snapshot.
func (s *suite) last() *mdctlv1.Report {
	if s.p == nil {
		return nil
	}
	frames := s.p.Frames()
	for i := len(frames) - 1; i >= 0; i-- {
		if r := report(frames[i]); r != nil {
			return r
		}
	}
	return nil
}

func (s *suite) epoch() uint64 { return s.last().GetConnEpoch() }

func stateOf(r *mdctlv1.Report, feed string) *mdctlv1.FeedStatus {
	for _, f := range r.GetFeeds() {
		if f.GetFeed() == feed {
			return f
		}
	}
	return nil
}

// desired sends the full list and waits for its Applied.
func (s *suite) desired(feeds []string) string {
	s.live++
	b, err := proto.Marshal(&mdctlv1.Desired{
		Version: &commonv1.Version{Epoch: 1, Seq: uint64(s.live)},
		Atoms:   []*mdctlv1.AtomAssignment{{Feeds: feeds}},
	})
	if err != nil {
		return err.Error()
	}
	digest := fmt.Sprintf("conformance-%d", s.live)
	if err := s.p.Send(&workerv1.WorkerDown{Msg: &workerv1.WorkerDown_Live{Live: &workerv1.Live{Contract: contract, Digest: digest, Payload: b}}}); err != nil {
		return "Live: " + err.Error()
	}
	if _, ok := s.p.Find(soon, func(f conform.Frame) bool { return f.GetApplied().GetDigest() == digest }); !ok {
		return fmt.Sprintf("no Applied with the digest of Live %d", s.live)
	}
	return ""
}

// settle waits up to d until the latest Report satisfies ok, and returns that Report.
func (s *suite) settle(d time.Duration, ok func(*mdctlv1.Report) bool) (*mdctlv1.Report, bool) {
	deadline := time.Now().Add(d)
	for {
		r := s.last()
		if r != nil && ok(r) {
			return r, true
		}
		if _, _, gone := s.p.Exited(); gone || time.Now().After(deadline) {
			return r, false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func describe(r *mdctlv1.Report, feed string) string {
	st := stateOf(r, feed)
	if st == nil {
		return feed + " is not in the Report"
	}
	name := strings.TrimPrefix(st.GetState().String(), "FEED_STATE_")
	if st.GetReason() != "" {
		name += " (" + st.GetReason() + ")"
	}
	return feed + " is " + name
}

func (s *suite) subscribed(feeds []string) string {
	r, ok := s.settle(s.cfg.Wait, func(r *mdctlv1.Report) bool {
		return !slices.ContainsFunc(feeds, func(f string) bool {
			return stateOf(r, f).GetState() != mdctlv1.FeedState_FEED_STATE_SUBSCRIBED
		})
	})
	if ok {
		return ""
	}
	for _, f := range feeds {
		if stateOf(r, f).GetState() != mdctlv1.FeedState_FEED_STATE_SUBSCRIBED {
			return fmt.Sprintf("%s after %s, want SUBSCRIBED", describe(r, f), s.cfg.Wait)
		}
	}
	return "the worker ended"
}

// checkFeeds sends the first Desired: nothing may come before it, every feed gets a state (PROTOCOL §13.4).
func (s *suite) checkFeeds(all []string) string {
	time.Sleep(200 * time.Millisecond)
	for _, f := range s.cfg.Feeds {
		if len(s.mon.log(f).msgs) > 0 {
			return f + " was published before the first Desired"
		}
	}
	if e := s.desired(all); e != "" {
		return e
	}
	if e := s.subscribed(s.cfg.Feeds); e != "" {
		return e
	}
	r, ok := s.settle(soon, func(r *mdctlv1.Report) bool {
		return stateOf(r, s.cfg.Refused).GetState() == mdctlv1.FeedState_FEED_STATE_REJECTED
	})
	switch {
	case !ok:
		return describe(r, s.cfg.Refused) + ", want REJECTED"
	case stateOf(r, s.cfg.Refused).GetReason() == "":
		return s.cfg.Refused + " is REJECTED without a reason"
	case s.epoch() != lastEpoch+1:
		return fmt.Sprintf("conn_epoch %d on the first connection, want InitPayload.conn_epoch + 1 = %d", s.epoch(), lastEpoch+1)
	}
	return ""
}

// publishing waits until each feed has n messages of an epoch after since.
func (s *suite) publishing(n int, since uint64) string {
	for _, f := range s.cfg.Feeds {
		topic, _, _ := strings.Cut(f, ".")
		want := n
		if !slices.Contains([]string{"trade", "aggtrade", "bestquote", "orderbook_delta"}, topic) {
			want = 1 // a kline or a funding rate may take its time
		}
		count := func() int {
			k := 0
			for _, m := range s.mon.log(f).msgs {
				if m.epoch > since {
					k++
				}
			}
			return k
		}
		if !s.mon.wait(s.cfg.Wait, func() bool { return count() >= want }) {
			return fmt.Sprintf("%s published %d messages in %s, want at least %d", f, count(), s.cfg.Wait, want)
		}
	}
	return ""
}

// checkHalt suspends an instrument: its feed waits, the session is not ended, and it comes back (PROTOCOL §13.4).
func (s *suite) checkHalt() string {
	feed := s.cfg.Feeds[0]
	_, ticker, _ := strings.Cut(feed, ".")
	if err := s.sym.Change(ticker, func(r *symbol.Info) { r.Status = symbol.Halted }); err != nil {
		return err.Error()
	}
	r, ok := s.settle(soon, func(r *mdctlv1.Report) bool {
		return stateOf(r, feed).GetState() == mdctlv1.FeedState_FEED_STATE_PENDING
	})
	if err := s.sym.Change(ticker, func(r *symbol.Info) { r.Status = symbol.Tradable }); err != nil {
		return err.Error()
	}
	switch {
	case !ok:
		return describe(r, feed) + " after SYM set the instrument HALTED, want PENDING"
	case stateOf(r, feed).GetReason() == "":
		return feed + " is PENDING without a reason"
	}
	return s.subscribed(s.cfg.Feeds)
}

// checkRelist gives an instrument a new UID, as a delist and a relist do (E02-D003): later events carry it.
func (s *suite) checkRelist() string {
	feed := s.cfg.Feeds[0]
	_, ticker, _ := strings.Cut(feed, ".")
	if err := s.sym.Change(ticker, func(r *symbol.Info) { r.UID += relistStep }); err != nil {
		return err.Error()
	}
	want := s.sym.Info(ticker).UID
	if !s.mon.wait(max(soon, s.cfg.Wait), func() bool {
		msgs := s.mon.log(feed).msgs
		return len(msgs) > 0 && msgs[len(msgs)-1].ev.GetUid() == want
	}) {
		return fmt.Sprintf("%s still carries the old uid %s after sym.v1.changed", feed, soon)
	}
	for _, f := range s.cfg.Feeds { // the snapshot follows the events
		if _, t, _ := strings.Cut(f, "."); topicOf(f) != book || t != ticker {
			continue
		}
		var got uint32
		for end := time.Now().Add(max(soon, s.cfg.Wait)); got != want; time.Sleep(20 * time.Millisecond) {
			v, e := s.view(f, &mdv1.ViewRequest{})
			if e != "" {
				return e
			}
			if got = v.GetBook().GetUid(); got != want && time.Now().After(end) {
				return fmt.Sprintf("md.view of %s still answers with the old uid %d", f, got)
			}
		}
	}
	return s.subscribed(s.cfg.Feeds)
}

// checkResubscribe drops a feed and takes it back: the list is the whole truth, not a change to it.
func (s *suite) checkResubscribe(all []string) string {
	feed := s.cfg.Feeds[0]
	rest := slices.DeleteFunc(slices.Clone(all), func(f string) bool { return f == feed })
	if e := s.desired(rest); e != "" {
		return e
	}
	if r, ok := s.settle(soon, func(r *mdctlv1.Report) bool { return stateOf(r, feed) == nil }); !ok {
		return describe(r, feed) + " after it left the list"
	}
	time.Sleep(500 * time.Millisecond) // what was already on its way
	before := len(s.mon.log(feed).msgs)
	time.Sleep(700 * time.Millisecond)
	if n := len(s.mon.log(feed).msgs) - before; n > 0 {
		return fmt.Sprintf("%s was published %d times after it left the list", feed, n)
	}
	if _, err := s.nc.Request(s.viewSubject(feed), nil, 500*time.Millisecond); err == nil {
		return "md.view of " + feed + " still answers after it left the list"
	}
	if e := s.desired(all); e != "" {
		return e
	}
	if e := s.subscribed(s.cfg.Feeds); e != "" {
		return e
	}
	if !s.mon.wait(s.cfg.Wait, func() bool { return len(s.mon.log(feed).msgs) > before }) {
		return feed + " was not published again after it came back to the list"
	}
	return ""
}

// checkReconnect breaks the source: a new conn_epoch, seq from 1, a book that starts over, a gap in the tape.
func (s *suite) checkReconnect(ctx context.Context) string {
	old := s.epoch()
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Wait)
	defer cancel()
	if err := s.cfg.Disrupt(ctx, s.p.PID()); err != nil {
		return "disrupt: " + err.Error()
	}
	if _, ok := s.settle(s.cfg.Wait, func(r *mdctlv1.Report) bool { return r.GetConnEpoch() > old }); !ok {
		return fmt.Sprintf("no Report with a conn_epoch above %d after the connection broke", old)
	}
	if e := s.publishing(1, old); e != "" {
		return "after the reconnect " + e
	}
	if e := s.subscribed(s.cfg.Feeds); e != "" {
		return "after the reconnect " + e
	}
	for _, f := range s.cfg.Feeds {
		switch topicOf(f) {
		case tape:
			v, e := s.view(f, &mdv1.ViewRequest{Limit: 5000})
			if e != "" {
				return e
			}
			if at, broke := v.GetTape().GetContinuousSinceNs(), s.lastBefore(f, old+1); at <= broke {
				return fmt.Sprintf("the tape of %s has continuous_since_ns %d, but the connection broke after %d", f, at, broke)
			}
			if e := s.tapePage(f, v.GetTape(), 5000); e != "" {
				return e
			}
		case book:
			if e := replay(s.mon.log(f).msgs, s.tick(f), nil); e != "" {
				return f + ": " + e
			}
		}
	}
	return ""
}

// lastBefore is the time of the feed's last event before conn_epoch.
func (s *suite) lastBefore(feed string, epoch uint64) int64 {
	var at int64
	for _, m := range s.mon.log(feed).msgs {
		if m.epoch < epoch {
			at = m.mdTs
		}
	}
	return at
}

// ---------- md.view ----------

type topicClass int

const (
	other topicClass = iota
	tape
	book
)

func topicOf(feed string) topicClass {
	switch topic, _, _ := strings.Cut(feed, "."); topic {
	case "trade", "aggtrade", "liquidation":
		return tape
	case "orderbook_delta":
		return book
	}
	return other
}

func (s *suite) viewSubject(feed string) string { return "md.v1.view." + s.root + "." + feed }

func (s *suite) view(feed string, req *mdv1.ViewRequest) (*mdv1.ViewReply, string) {
	b, err := proto.Marshal(req)
	if err != nil {
		return nil, err.Error()
	}
	m, err := s.nc.Request(s.viewSubject(feed), b, soon)
	if err != nil {
		return nil, "md.view of " + feed + ": " + err.Error()
	}
	if len(m.Data) > 1<<20 {
		return nil, fmt.Sprintf("md.view of %s: a reply of %d bytes", feed, len(m.Data))
	}
	v, err := conform.Decode[mdv1.ViewReply](m.Data)
	if err != nil {
		return nil, "md.view of " + feed + ": not a ViewReply"
	}
	return v, ""
}

func (s *suite) checkOtherViews() string {
	for _, f := range s.cfg.Feeds {
		if topicOf(f) != other {
			continue
		}
		v, e := s.view(f, &mdv1.ViewRequest{})
		if e != "" {
			return e
		}
		if v.GetError() != "unsupported" {
			return fmt.Sprintf("md.view of %s: error %q, want unsupported", f, v.GetError())
		}
	}
	return ""
}

func (s *suite) tapes() {
	ran := false
	for _, f := range s.cfg.Feeds {
		if topicOf(f) != tape {
			continue
		}
		ran = true
		if e := s.checkTape(f); e != "" {
			s.add(CheckTape, e)
			return
		}
	}
	if !ran {
		s.skip("no trade, aggtrade or liquidation feed", CheckTape)
		return
	}
	s.add(CheckTape, "")
}

// checkTape pages through a tape and compares it with what was published (PROTOCOL §7.1, §13.6).
func (s *suite) checkTape(feed string) string {
	if !s.mon.wait(s.cfg.Wait, func() bool { return len(s.mon.log(feed).msgs) >= 3 }) {
		return feed + " has fewer than 3 events to page through"
	}
	var before *mdv1.Cursor
	seen := 0
	for page := 0; page < 3; page++ {
		v, e := s.view(feed, &mdv1.ViewRequest{Limit: 2, Before: before})
		if e != "" {
			return e
		}
		t := v.GetTape()
		if v.GetError() != "" || t == nil {
			return fmt.Sprintf("md.view of %s: error %q and no tape", feed, v.GetError())
		}
		if e := s.tapePage(feed, t, 2); e != "" {
			return e
		}
		if before != nil && len(t.GetEvents()) > 0 {
			ev := t.GetEvents()[0]
			if ev.GetConnEpoch() == before.GetConnEpoch() && ev.GetSeq() != before.GetSeq()-1 {
				return fmt.Sprintf("md.view of %s: the page before seq %d starts at %d", feed, before.GetSeq(), ev.GetSeq())
			}
		}
		seen += len(t.GetEvents())
		if !t.GetMore() {
			if t.GetNext() != nil {
				return "md.view of " + feed + ": next is set and more is false"
			}
			break
		}
		if before = t.GetNext(); before == nil {
			return "md.view of " + feed + ": more is true and next is not set"
		}
	}
	if seen < 3 {
		return fmt.Sprintf("md.view of %s: %d events over the pages, and at least 3 were published", feed, seen)
	}

	msgs := s.mon.log(feed).msgs
	since := msgs[len(msgs)-1].mdTs
	v, e := s.view(feed, &mdv1.ViewRequest{SinceNs: &since})
	if e != "" {
		return e
	}
	evs := v.GetTape().GetEvents()
	if len(evs) == 0 {
		return "md.view of " + feed + ": since_ns of a published event returns nothing"
	}
	for _, ev := range evs {
		if ev.GetMdTsNs() < since {
			return fmt.Sprintf("md.view of %s: since_ns %d returned an event of %d", feed, since, ev.GetMdTsNs())
		}
	}
	if v, e = s.view(feed, &mdv1.ViewRequest{Limit: 5001}); e != "" {
		return e
	}
	if v.GetError() != "invalid" {
		return fmt.Sprintf("md.view of %s: limit 5001 gets error %q, want invalid", feed, v.GetError())
	}
	return ""
}

// tapePage checks one page: newest first, contiguous unless a gap says otherwise, and each event is the one that was
// published under its cursor.
func (s *suite) tapePage(feed string, t *mdv1.TapePage, limit int) string {
	bad := func(format string, a ...any) string { return "md.view of " + feed + ": " + fmt.Sprintf(format, a...) }
	if len(t.GetEvents()) > limit {
		return bad("%d events, limit %d", len(t.GetEvents()), limit)
	}
	byCursor := map[[2]uint64]*message{}
	msgs := s.mon.log(feed).msgs
	for _, m := range msgs {
		byCursor[[2]uint64{m.epoch, m.seq}] = m
	}
	head := t.GetHead()
	if head == nil {
		return bad("no head")
	}
	var prev *mdv1.TapeEvent
	for _, ev := range t.GetEvents() {
		at := &message{epoch: ev.GetConnEpoch(), seq: ev.GetSeq()}
		if at.after(head.GetConnEpoch(), head.GetSeq()) {
			return bad("event (%d, %d) is past head (%d, %d)", at.epoch, at.seq, head.GetConnEpoch(), head.GetSeq())
		}
		if prev != nil {
			switch {
			case at.epoch == prev.GetConnEpoch() && at.seq != prev.GetSeq()-1:
				return bad("seq %d comes after %d: newest first, and none left out", at.seq, prev.GetSeq())
			case at.epoch > prev.GetConnEpoch():
				return bad("conn_epoch %d comes after %d", at.epoch, prev.GetConnEpoch())
			case at.epoch < prev.GetConnEpoch() && len(t.GetGaps()) == 0:
				return bad("the page crosses from conn_epoch %d to %d without a gap", prev.GetConnEpoch(), at.epoch)
			}
		}
		prev = ev
		m := byCursor[[2]uint64{at.epoch, at.seq}]
		if m == nil { // it may still be on its way to this side
			if len(msgs) > 0 && !at.after(msgs[len(msgs)-1].epoch, msgs[len(msgs)-1].seq) {
				return bad("event (%d, %d) was never published", at.epoch, at.seq)
			}
			continue
		}
		if ev.GetMdTsNs() != m.mdTs || !proto.Equal(ev.GetEvent(), m.ev) {
			return bad("event (%d, %d) is not the one that was published", at.epoch, at.seq)
		}
	}
	return ""
}

// ---------- the book ----------

func (s *suite) books() {
	var feeds []string
	for _, f := range s.cfg.Feeds {
		if topicOf(f) == book {
			feeds = append(feeds, f)
		}
	}
	if len(feeds) == 0 {
		s.skip("no orderbook_delta feed", CheckBook, CheckSnapshot)
		return
	}
	for _, f := range feeds {
		if e := replay(s.mon.log(f).msgs, s.tick(f), nil); e != "" {
			s.add(CheckBook, f+": "+e)
			s.skip("the book is wrong already", CheckSnapshot)
			return
		}
	}
	s.add(CheckBook, "")
	for _, f := range feeds {
		if e := s.checkSnapshot(f); e != "" {
			s.add(CheckSnapshot, e)
			return
		}
	}
	s.add(CheckSnapshot, "")
}

// checkSnapshot asks for the book a few times and compares each with the increments up to its cursor.
func (s *suite) checkSnapshot(feed string) string {
	for i := 0; i < 5; i++ {
		var b *mdv1.BookSnapshot
		for deadline := time.Now().Add(s.cfg.Wait); b == nil; time.Sleep(20 * time.Millisecond) {
			v, e := s.view(feed, &mdv1.ViewRequest{})
			if e != "" {
				return e
			}
			if b = v.GetBook(); b == nil && (v.GetError() != "not_synced" || time.Now().After(deadline)) {
				return fmt.Sprintf("md.view of %s: error %q and no book", feed, v.GetError())
			}
		}
		_, ticker, _ := strings.Cut(feed, ".")
		if !s.uidOK(ticker, b.GetUid()) {
			return fmt.Sprintf("md.view of %s: uid %d is not SYM's", feed, b.GetUid())
		}
		if !s.mon.wait(soon, func() bool {
			msgs := s.mon.log(feed).msgs
			last := msgs[len(msgs)-1]
			return !(&message{epoch: b.GetConnEpoch(), seq: b.GetSeq()}).after(last.epoch, last.seq)
		}) {
			return fmt.Sprintf("md.view of %s: the snapshot is at (%d, %d), which was never published", feed, b.GetConnEpoch(), b.GetSeq())
		}
		if e := replay(s.mon.log(feed).msgs, s.tick(feed), b); e != "" {
			return "md.view of " + feed + ": " + e
		}
		time.Sleep(150 * time.Millisecond)
	}
	return ""
}

// tick is the instrument's price_tick, which tells one price level from the next.
func (s *suite) tick(feed string) float64 {
	_, ticker, _ := strings.Cut(feed, ".")
	if t := s.sym.Info(ticker).Filters[symbol.PriceTick]; t > 0 {
		return t
	}
	return 1e-12
}

// side is one side of a replayed book, by the price in ticks: 99.99 and 99.99000000000001 are one level.
type side map[int64]float64

// replay folds the increments as the SDK does: a reset replaces the book, a level replaces its price, qty 0 removes
// it. With snap it stops at the snapshot's cursor and compares.
func replay(msgs []*message, tick float64, snap *mdv1.BookSnapshot) string {
	bids, asks := side{}, side{}
	fold := func(into side, levels []*mdv1.Level) string {
		for _, l := range levels {
			at := int64(math.Round(l.GetPrice() / tick))
			switch {
			case l.GetQty() < 0 || l.GetPrice() <= 0:
				return fmt.Sprintf("level %v at %v", l.GetQty(), l.GetPrice())
			case l.GetQty() == 0:
				delete(into, at)
			default:
				into[at] = l.GetQty()
			}
		}
		return ""
	}
	var epoch uint64
	for _, m := range msgs {
		d := m.ev.GetOrderBookDelta()
		if d == nil {
			continue
		}
		if m.epoch != epoch && !d.GetReset_() {
			return fmt.Sprintf("the first message of conn_epoch %d is not a reset", m.epoch)
		}
		epoch = m.epoch
		if d.GetReset_() {
			clear(bids)
			clear(asks)
		}
		if e := firstOf(fold(bids, d.GetBids()), fold(asks, d.GetAsks())); e != "" {
			return fmt.Sprintf("%s (seq %d)", e, m.seq)
		}
		if len(bids) > 0 && len(asks) > 0 {
			if b, a := slices.Max(slices.Collect(maps.Keys(bids))), slices.Min(slices.Collect(maps.Keys(asks))); b >= a {
				return fmt.Sprintf("the book is crossed after seq %d: bid %v, ask %v; an increment was lost, or a level not deleted", m.seq, float64(b)*tick, float64(a)*tick)
			}
		}
		if snap != nil && m.epoch == snap.GetConnEpoch() && m.seq == snap.GetSeq() {
			return firstOf(sameSide("bid", bids, tick, snap.GetBids(), true), sameSide("ask", asks, tick, snap.GetAsks(), false))
		}
	}
	if snap != nil {
		return fmt.Sprintf("the snapshot is at (%d, %d), which was never published", snap.GetConnEpoch(), snap.GetSeq())
	}
	return ""
}

// sameSide compares the levels a snapshot has, best first, with the same number of the replayed book's. A worker may
// keep fewer levels than it publishes, but not none.
func sameSide(name string, have side, tick float64, levels []*mdv1.Level, desc bool) string {
	prices := slices.Sorted(maps.Keys(have))
	if desc {
		slices.Reverse(prices)
	}
	if len(levels) == 0 && len(prices) > 0 {
		return "the snapshot has no " + name
	}
	for i, l := range levels {
		if i >= len(prices) {
			return fmt.Sprintf("the snapshot has %d %ss, the increments give %d", len(levels), name, len(prices))
		}
		if qty := have[prices[i]]; int64(math.Round(l.GetPrice()/tick)) != prices[i] || math.Abs(l.GetQty()-qty) > 1e-9*math.Abs(l.GetQty()) {
			return fmt.Sprintf("%s %d of the snapshot is %v x %v, the increments give %v x %v", name, i+1, l.GetPrice(), l.GetQty(), float64(prices[i])*tick, qty)
		}
	}
	return ""
}
