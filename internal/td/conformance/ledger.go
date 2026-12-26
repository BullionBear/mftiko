//go:build unix

package conformance

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	"github.com/BullionBear/mftiko/internal/platform/conform"
)

// event is one td.evt message.
type event struct {
	at time.Time
	*tdv1.AccountEvent
}

func (e event) order() *tdv1.Order { return e.GetOrderUpdate().GetOrder() }

// ledger is what one incarnation has published, and the first thing that was wrong with it.
type ledger struct {
	key         string
	incarnation uint32

	mu     sync.Mutex
	events []event
	wake   chan struct{} // closed and replaced at every event
	err    string
	silent map[string]string // client order ids that must not appear, and why
	orders map[string]*tdv1.OrderUpdate
	ended  map[string]bool
	fills  map[string]bool
}

func newLedger(key string, incarnation uint32) *ledger {
	return &ledger{
		key: key, incarnation: incarnation, wake: make(chan struct{}), silent: map[string]string{},
		orders: map[string]*tdv1.OrderUpdate{}, ended: map[string]bool{}, fills: map[string]bool{},
	}
}

func terminal(s tdv1.OrderStatus) bool {
	switch s {
	case tdv1.OrderStatus_ORDER_STATUS_FILLED, tdv1.OrderStatus_ORDER_STATUS_CANCELLED,
		tdv1.OrderStatus_ORDER_STATUS_REJECTED, tdv1.OrderStatus_ORDER_STATUS_EXPIRED:
		return true
	}
	return false
}

func (l *ledger) fail(format string, args ...any) {
	if l.err == "" {
		l.err = fmt.Sprintf(format, args...)
	}
}

func (l *ledger) problem() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *ledger) receive(m *nats.Msg) {
	l.mu.Lock()
	defer l.mu.Unlock()
	defer func() { close(l.wake); l.wake = make(chan struct{}) }()
	ev, err := conform.Decode[tdv1.AccountEvent](m.Data)
	if err != nil {
		l.fail("a td.evt message is not an AccountEvent")
		return
	}
	e := event{time.Now(), ev}
	l.events = append(l.events, e)
	if want := uint64(len(l.events)); e.GetSeq() != want {
		l.fail("seq %d, want %d: it starts at 1 in each incarnation and has no holes", e.GetSeq(), want)
	}
	if s := e.GetSource(); s.GetKey() != l.key || s.GetIncarnation() != l.incarnation {
		l.fail("seq %d: source is %s/%d, want %s/%d", e.GetSeq(), s.GetKey(), s.GetIncarnation(), l.key, l.incarnation)
	}
	switch x := e.GetEvent().(type) {
	case *tdv1.AccountEvent_OrderUpdate:
		l.update(e.GetSeq(), x.OrderUpdate)
	case *tdv1.AccountEvent_Fill:
		l.fill(e.GetSeq(), x.Fill)
	case *tdv1.AccountEvent_Recon:
		if x.Recon.GetIncarnation() != l.incarnation {
			l.fail("seq %d: Recon.incarnation is %d, want %d", e.GetSeq(), x.Recon.GetIncarnation(), l.incarnation)
		}
		l.numbers(e.GetSeq(), x.Recon.GetBalances(), x.Recon.GetPositions())
		// What the snapshot has is the state from here on.
		l.orders = map[string]*tdv1.OrderUpdate{}
		for _, o := range x.Recon.GetOpenOrders() {
			if terminal(o.GetStatus()) {
				l.fail("seq %d: Recon has order %s, which is %s", e.GetSeq(), name(o), o.GetStatus())
			}
			if l.ended[idOf(o)] {
				l.fail("seq %d: order %s had ended and is open again in a Recon", e.GetSeq(), name(o))
			}
			l.orders[idOf(o)] = &tdv1.OrderUpdate{Order: o}
		}
	case *tdv1.AccountEvent_BalanceUpdate:
		l.numbers(e.GetSeq(), x.BalanceUpdate.GetBalances(), nil)
	case *tdv1.AccountEvent_PositionUpdate:
		l.numbers(e.GetSeq(), nil, x.PositionUpdate.GetPositions())
	default:
		l.fail("seq %d is empty", e.GetSeq())
	}
}

// idOf is how an order is followed: a client order id does not change, and an order id comes later.
func idOf(o *tdv1.Order) string { return cmp.Or(o.GetClientOrderId(), "order id "+o.GetOrderId()) }

func name(o *tdv1.Order) string { return idOf(o) }

func bad(v ...float64) bool {
	return slices.ContainsFunc(v, func(x float64) bool { return math.IsNaN(x) || math.IsInf(x, 0) })
}

func (l *ledger) numbers(seq uint64, bals []*tdv1.Balance, poss []*tdv1.Position) {
	for _, b := range bals {
		if b.GetAsset() == "" || bad(b.GetFree(), b.GetLocked(), b.GetPrelock()) {
			l.fail("seq %d: balance %v", seq, b)
		}
	}
	for _, p := range poss {
		if p.GetUid() == 0 || bad(p.GetSize(), p.GetEntryPrice(), p.GetMarkPrice(), p.GetUnrealizedPnl(), p.GetLeverage()) {
			l.fail("seq %d: position %v", seq, p)
		}
	}
}

// causes are the statuses that go with each cause (PROTOCOL §7.2). A nil list leaves the status as it was.
var causes = map[tdv1.OrderCause][]tdv1.OrderStatus{
	tdv1.OrderCause_ORDER_CAUSE_SUBMITTED:        {tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW},
	tdv1.OrderCause_ORDER_CAUSE_ACKNOWLEDGED:     {tdv1.OrderStatus_ORDER_STATUS_NEW},
	tdv1.OrderCause_ORDER_CAUSE_ACCEPTED:         {tdv1.OrderStatus_ORDER_STATUS_ACCEPTED},
	tdv1.OrderCause_ORDER_CAUSE_FILLED:           {tdv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED, tdv1.OrderStatus_ORDER_STATUS_FILLED},
	tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED: nil,
	tdv1.OrderCause_ORDER_CAUSE_CANCELLED:        {tdv1.OrderStatus_ORDER_STATUS_CANCELLED},
	tdv1.OrderCause_ORDER_CAUSE_CANCEL_REJECTED:  nil,
	tdv1.OrderCause_ORDER_CAUSE_REJECTED:         {tdv1.OrderStatus_ORDER_STATUS_REJECTED},
	tdv1.OrderCause_ORDER_CAUSE_EXPIRED:          {tdv1.OrderStatus_ORDER_STATUS_EXPIRED},
	tdv1.OrderCause_ORDER_CAUSE_OUTCOME_UNKNOWN:  {tdv1.OrderStatus_ORDER_STATUS_UNKNOWN},
	tdv1.OrderCause_ORDER_CAUSE_RECONCILED: {
		tdv1.OrderStatus_ORDER_STATUS_NEW, tdv1.OrderStatus_ORDER_STATUS_ACCEPTED, tdv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED,
		tdv1.OrderStatus_ORDER_STATUS_FILLED, tdv1.OrderStatus_ORDER_STATUS_CANCELLED, tdv1.OrderStatus_ORDER_STATUS_REJECTED,
		tdv1.OrderStatus_ORDER_STATUS_EXPIRED, tdv1.OrderStatus_ORDER_STATUS_UNKNOWN,
	},
}

func (l *ledger) update(seq uint64, u *tdv1.OrderUpdate) {
	o := u.GetOrder()
	if o == nil {
		l.fail("seq %d: an OrderUpdate without an order", seq)
		return
	}
	id := idOf(o)
	what := fmt.Sprintf("seq %d: order %s, %s with %s", seq, id, short(u.GetCause()), short(o.GetStatus()))
	want, known := causes[u.GetCause()]
	was := l.orders[id]
	switch {
	case !known:
		l.fail("%s: not a cause of PROTOCOL §7.2", what)
	case want != nil && !slices.Contains(want, o.GetStatus()):
		l.fail("%s: the cause and the status do not go together", what)
	case want == nil && was != nil && o.GetStatus() != was.GetOrder().GetStatus():
		l.fail("%s: a cancel in flight does not change the status, which was %s", what, short(was.GetOrder().GetStatus()))
	case l.silent[id] != "":
		l.fail("%s: %s", what, l.silent[id])
	case l.ended[id]:
		l.fail("%s: it had ended", what)
	case o.GetUid() == 0:
		l.fail("%s: no uid", what)
	case bad(o.GetQty(), o.GetQuoteQty(), o.GetPrice(), o.GetFilledQty(), o.GetAvgPrice()):
		l.fail("%s: a number that is not one", what)
	case was != nil && less(o.GetFilledQty(), was.GetOrder().GetFilledQty()):
		l.fail("%s: filled_qty went from %v back to %v", what, was.GetOrder().GetFilledQty(), o.GetFilledQty())
	case terminal(o.GetStatus()) && o.GetCancelSentNs() != 0:
		l.fail("%s: cancel_sent_ns is set on an order that ended", what)
	case u.GetCause() == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED && o.GetCancelSentNs() == 0:
		l.fail("%s: cancel_sent_ns is not set", what)
	case u.GetCause() == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REJECTED && o.GetCancelSentNs() != 0:
		l.fail("%s: cancel_sent_ns is still set", what)
	case was != nil && was.GetCause() == u.GetCause() && diffOrder(was.GetOrder(), o) == "":
		l.fail("%s: the same change was published twice", what)
	}
	l.orders[id] = u
	if terminal(o.GetStatus()) {
		l.ended[id] = true
	}
}

func (l *ledger) fill(seq uint64, f *tdv1.Fill) {
	id := fmt.Sprintf("%d/%s", f.GetUid(), f.GetFillId())
	switch {
	case f.GetUid() == 0 || f.GetFillId() == "":
		l.fail("seq %d: a Fill needs a uid and a fill_id: %v", seq, f)
	case l.fills[id]:
		l.fail("seq %d: fill %s was published twice", seq, id)
	case bad(f.GetPrice(), f.GetQty(), f.GetFee()) || f.GetQty() <= 0:
		l.fail("seq %d: fill %s has qty %v at %v", seq, id, f.GetQty(), f.GetPrice())
	}
	l.fills[id] = true
}

func short[E fmt.Stringer](e E) string {
	s := e.String()
	for _, p := range []string{"ORDER_CAUSE_", "ORDER_STATUS_", "ACCOUNT_STATE_"} {
		s = strings.TrimPrefix(s, p)
	}
	return s
}

// near compares two quantities or prices that went through a venue as text.
func near(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*max(1, math.Abs(a), math.Abs(b))
}

func less(a, b float64) bool { return a < b && !near(a, b) }

// diffOrder is where two states of an order differ. The times are not compared.
func diffOrder(a, b *tdv1.Order) string {
	for _, x := range []struct {
		field string
		same  bool
	}{
		{"uid", a.GetUid() == b.GetUid()},
		{"client_order_id", a.GetClientOrderId() == b.GetClientOrderId()},
		{"order_id", a.GetOrderId() == b.GetOrderId()},
		{"side", a.GetSide() == b.GetSide()},
		{"order_type", a.GetOrderType() == b.GetOrderType()},
		{"status", a.GetStatus() == b.GetStatus()},
		{"qty", near(a.GetQty(), b.GetQty())},
		{"price", near(a.GetPrice(), b.GetPrice())},
		{"filled_qty", near(a.GetFilledQty(), b.GetFilledQty())},
		{"avg_price", near(a.GetAvgPrice(), b.GetAvgPrice())},
		{"cancel_sent_ns", (a.GetCancelSentNs() == 0) == (b.GetCancelSentNs() == 0)},
	} {
		if !x.same {
			return x.field
		}
	}
	return ""
}

// expectSilence has any later event of the order counted as a mistake.
func (l *ledger) expectSilence(cid, why string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.silent[cid] = why
}

// find waits up to d for the first event that ok takes.
func (l *ledger) find(d time.Duration, ok func(event) bool) (event, bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	for seen := 0; ; {
		l.mu.Lock()
		events, wake := l.events, l.wake
		l.mu.Unlock()
		for ; seen < len(events); seen++ {
			if ok(events[seen]) {
				return events[seen], true
			}
		}
		select {
		case <-wake:
		case <-timer.C:
			return event{}, false
		}
	}
}

// of are the updates of one order so far.
func (l *ledger) of(cid string) (out []event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.events {
		if e.order().GetClientOrderId() == cid {
			out = append(out, e)
		}
	}
	return out
}

// story is the updates of an order, for the detail of a failure.
func (l *ledger) story(cid string) string {
	var out []string
	for _, e := range l.of(cid) {
		out = append(out, short(e.GetOrderUpdate().GetCause())+"/"+short(e.order().GetStatus()))
	}
	if len(out) == 0 {
		return "no events"
	}
	return strings.Join(out, ", ")
}

// state is what the events up to seq add up to, as an SDK keeps it (PROTOCOL §9.6).
type state struct {
	orders    map[string]*tdv1.Order
	balances  map[string]*tdv1.Balance
	positions map[uint32]*tdv1.Position
}

func (l *ledger) at(seq uint64) *state {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := &state{}
	s.replace(&tdv1.Recon{})
	for _, e := range l.events {
		if e.GetSeq() > seq {
			break
		}
		switch x := e.GetEvent().(type) {
		case *tdv1.AccountEvent_Recon:
			s.replace(x.Recon)
		case *tdv1.AccountEvent_OrderUpdate:
			if o := x.OrderUpdate.GetOrder(); terminal(o.GetStatus()) {
				delete(s.orders, idOf(o))
			} else {
				s.orders[idOf(o)] = o
			}
		case *tdv1.AccountEvent_BalanceUpdate:
			for _, b := range x.BalanceUpdate.GetBalances() {
				s.balances[b.GetAsset()] = b
			}
		case *tdv1.AccountEvent_PositionUpdate:
			for _, p := range x.PositionUpdate.GetPositions() {
				s.positions[p.GetUid()] = p
			}
		}
	}
	return s
}

func (s *state) replace(r *tdv1.Recon) {
	s.orders, s.balances, s.positions = map[string]*tdv1.Order{}, map[string]*tdv1.Balance{}, map[uint32]*tdv1.Position{}
	for _, o := range r.GetOpenOrders() {
		s.orders[idOf(o)] = o
	}
	for _, b := range r.GetBalances() {
		s.balances[b.GetAsset()] = b
	}
	for _, p := range r.GetPositions() {
		s.positions[p.GetUid()] = p
	}
}

// diff is where a snapshot and the events up to its seq disagree. A balance or position of 0 is the same as none.
func (s *state) diff(r *tdv1.Recon) string {
	snap := &state{}
	snap.replace(r)
	if len(snap.orders) != len(r.GetOpenOrders()) {
		return "the snapshot has one order twice"
	}
	for id, o := range snap.orders {
		mine := s.orders[id]
		if mine == nil {
			return fmt.Sprintf("the snapshot has order %s, and the events do not", id)
		}
		if f := diffOrder(mine, o); f != "" {
			return fmt.Sprintf("order %s: %s differs, the events have %v and the snapshot %v", id, f, mine, o)
		}
	}
	for id := range s.orders {
		if snap.orders[id] == nil {
			return fmt.Sprintf("the events have order %s open, and the snapshot does not", id)
		}
	}
	for a := range both(s.balances, snap.balances) {
		x, y := s.balances[a], snap.balances[a]
		if !near(x.GetFree(), y.GetFree()) || !near(x.GetLocked(), y.GetLocked()) || !near(x.GetPrelock(), y.GetPrelock()) {
			return fmt.Sprintf("balance %s: the events have %v and the snapshot %v", a, x, y)
		}
	}
	for u := range both(s.positions, snap.positions) {
		if x, y := s.positions[u], snap.positions[u]; !near(x.GetSize(), y.GetSize()) {
			return fmt.Sprintf("position %d: the events have %v and the snapshot %v", u, x, y)
		}
	}
	return ""
}

func both[K comparable, V any](a, b map[K]V) map[K]bool {
	out := map[K]bool{}
	for k := range a {
		out[k] = true
	}
	for k := range b {
		out[k] = true
	}
	return out
}
