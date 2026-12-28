package main

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	symv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/sym/v1"
	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/wire/decimal"
)

const (
	batch = 20 // orders in one BatchCancel

	validity = 5 * time.Second // of a request, when it names none
	skew     = time.Second
	stuck    = 5 * time.Minute // an order nobody can say anything about

	remembered = 100_000 // client order ids
)

const (
	codeDegraded    = int32(tdv1.RejectCode_REJECT_CODE_ACCOUNT_DEGRADED)
	codeHedge       = int32(tdv1.RejectCode_REJECT_CODE_HEDGE_MODE)
	codeNotTradable = int32(tdv1.RejectCode_REJECT_CODE_VENUE_NOT_TRADABLE)
	codeInvalid     = int32(tdv1.RejectCode_REJECT_CODE_INVALID_ORDER)
	codeNotOpen     = int32(tdv1.RejectCode_REJECT_CODE_ORDER_NOT_OPEN)
	codeBusy        = int32(tdv1.RejectCode_REJECT_CODE_RATE_LIMITED)
	codeNotPlaced   = int32(tdv1.RejectCode_REJECT_CODE_NOT_PLACED)
)

// account is what the platform sees: td.order, td.view and td.evt over one venue account. One lock covers the state and
// the publishing, so that a snapshot and its seq are of one moment (PROTOCOL §14.7).
type account struct {
	venue       *venue
	syms        *symbols
	source      *commonv1.WorkerRef
	incarnation uint32
	publish     func([]byte)
	report      func(*tdctlv1.Report)
	requests    chan func() // to the venue, one after the other: a cancel does not overtake its order

	mu         sync.Mutex
	seq        uint64
	state      tdv1.AccountState
	reason     string
	reconciled int64
	covered    uint64                 // the venue's event that the last snapshot went up to
	first      map[uint32]int64       // when an instrument was first traded
	orders     map[string]*tdv1.Order // the open ones, by client order id
	asking     map[string]bool        // orders whose fate is being asked
	lost       int                    // of those, how many for too long
	positions  map[uint32]*tdv1.Position
	balance    *tdv1.Balance
	seen       map[string]*request
	order      []string // of seen, oldest first
}

// request is a Submit that was answered. The same one gets the same answer and is not sent again (§14.5).
type request struct {
	content // for an order that a recon found, only what the venue knows
	partial bool
	ended   bool
	reply   *tdv1.OrderReply
}

type content struct {
	uid        uint32
	side       commonv1.Side
	typ        commonv1.OrderType
	qty, price string // on the instrument's grid
	rest       string // what a venue does not give back
}

func newAccount(v *venue, s *symbols, source *commonv1.WorkerRef) *account {
	return &account{
		venue: v, syms: s, source: source, incarnation: source.GetIncarnation(), requests: make(chan func(), 1024),
		first: map[uint32]int64{}, orders: map[string]*tdv1.Order{}, asking: map[string]bool{},
		positions: map[uint32]*tdv1.Position{}, seen: map[string]*request{},
	}
}

// ---------- td.evt ----------

func (a *account) emit(ev *tdv1.AccountEvent) {
	a.seq++
	ev.Seq, ev.Source = a.seq, a.source
	b, err := proto.Marshal(ev)
	if err != nil {
		log.Printf("event: %v", err)
		return
	}
	a.publish(b)
}

func (a *account) say(o *tdv1.Order, cause tdv1.OrderCause, code int32, reason string) {
	o.TdTsNs = time.Now().UnixNano()
	a.emit(&tdv1.AccountEvent{Event: &tdv1.AccountEvent_OrderUpdate{OrderUpdate: &tdv1.OrderUpdate{Order: o, Cause: cause, Code: code, Reason: reason}}})
}

// end publishes the last state of an order and forgets it.
func (a *account) end(o *tdv1.Order, st tdv1.OrderStatus, cause tdv1.OrderCause, code int32, reason string) {
	o.Status, o.CancelSentNs = st, 0
	delete(a.orders, o.GetClientOrderId())
	if r := a.seen[o.GetClientOrderId()]; r != nil {
		r.ended = true
	}
	a.say(o, cause, code, reason)
}

// learn takes an order as the venue has it. The answer to a request and the private connection both say it, in either
// order; what is not news is dropped, so nothing is published twice and nothing goes back (§14.8).
func (a *account) learn(v *venueOrder, cause tdv1.OrderCause) {
	o := a.orders[v.ClientID]
	if o == nil || v.Filled < o.GetFilledQty() || v.Status == o.GetStatus() && v.Filled == o.GetFilledQty() {
		return
	}
	o.OrderId, o.FilledQty, o.ExchTsNs = v.ID, v.Filled, v.AtNs
	if v.Filled > 0 {
		o.AvgPrice = proto.Float64(v.AvgPrice)
	}
	if cause == 0 {
		cause = map[tdv1.OrderStatus]tdv1.OrderCause{
			tdv1.OrderStatus_ORDER_STATUS_ACCEPTED:  tdv1.OrderCause_ORDER_CAUSE_ACCEPTED,
			tdv1.OrderStatus_ORDER_STATUS_FILLED:    tdv1.OrderCause_ORDER_CAUSE_FILLED,
			tdv1.OrderStatus_ORDER_STATUS_CANCELLED: tdv1.OrderCause_ORDER_CAUSE_CANCELLED,
			tdv1.OrderStatus_ORDER_STATUS_EXPIRED:   tdv1.OrderCause_ORDER_CAUSE_EXPIRED,
		}[v.Status]
	}
	if !open(v.Status) {
		a.end(o, v.Status, cause, 0, "")
		return
	}
	o.Status = v.Status
	a.say(o, cause, 0, "")
}

// tell sends a Report: the whole of it, at every change (§14.4).
func (a *account) tell() {
	r := &tdctlv1.Report{State: a.state, Reason: a.reason, ReconciledAtNs: a.reconciled, OpenOrders: uint32(len(a.orders)), FirstSubmitNs: map[uint32]int64{}}
	for uid, at := range a.first {
		r.FirstSubmitNs[uid] = at
	}
	a.report(r)
}

func (a *account) become(st tdv1.AccountState, reason string) {
	a.state, a.reason = st, reason
	a.tell()
}

// ---------- td.order ----------

func refuse(id string, code int32, reason string) *tdv1.OrderReply {
	return &tdv1.OrderReply{Code: code, Reason: reason, ClientOrderId: id}
}

// handle answers one td.order request. then is what to do after the reply has gone out.
func (a *account) handle(b []byte) (reply *tdv1.OrderReply, then func()) {
	q := &tdv1.OrderRequest{}
	if err := proto.Unmarshal(b, q); err != nil {
		return refuse("", codeInvalid, "the request does not parse"), nil
	}
	switch r := q.GetReq().(type) {
	case *tdv1.OrderRequest_Submit:
		return a.submit(r.Submit)
	case *tdv1.OrderRequest_Cancel:
		id := r.Cancel.GetClientOrderId()
		reply, then = a.cancel([]string{id})
		reply.ClientOrderId = id
		return reply, then
	case *tdv1.OrderRequest_BatchCancel:
		var ids []string
		for _, o := range r.BatchCancel.GetOrders() {
			ids = append(ids, o.GetClientOrderId())
		}
		if len(ids) == 0 || len(ids) > batch {
			return refuse("", codeInvalid, fmt.Sprintf("a BatchCancel has 1 to %d orders", batch)), nil
		}
		return a.cancel(ids)
	}
	return refuse("", codeInvalid, "the request is empty"), nil
}

func (a *account) submit(s *tdv1.Submit) (*tdv1.OrderReply, func()) {
	id := s.GetClientOrderId()
	if id == "" {
		return refuse("", codeInvalid, "client_order_id is empty"), nil
	}
	info, err := a.syms.byUID(s.GetUid())
	o, c := draft(s, info)
	a.mu.Lock()
	defer a.mu.Unlock()
	if was := a.seen[id]; was != nil {
		if was.partial {
			c.rest = ""
		}
		if was.content != c {
			return refuse(id, codeInvalid, "client_order_id was used for another order"), nil
		}
		return was.reply, nil
	}
	reply := &tdv1.OrderReply{Accepted: true, ClientOrderId: id}
	if err != nil {
		reply = refuse(id, codeInvalid, err.Error())
	} else if code, why := a.refuses(s, o, info); code != 0 {
		reply = refuse(id, code, why)
	}
	a.remember(id, &request{content: c, reply: reply})
	if !reply.GetAccepted() {
		return reply, nil
	}
	within := validity
	if ms := s.GetRecvWindowMs(); ms > 0 {
		within = min(time.Duration(ms)*time.Millisecond, time.Minute)
	}
	return reply, func() {
		a.place(o, venueOrder{
			ClientID: id, Ticker: info.GetUniversalTicker(), Sell: s.GetSide() == commonv1.Side_SIDE_SELL,
			Market: s.GetOrderType() == commonv1.OrderType_ORDER_TYPE_MARKET, PostOnly: s.GetTif() == commonv1.TimeInForce_TIME_IN_FORCE_POST_ONLY,
			Immediate:  s.GetTif() == commonv1.TimeInForce_TIME_IN_FORCE_IOC || s.GetTif() == commonv1.TimeInForce_TIME_IN_FORCE_FOK,
			ReduceOnly: s.GetReduceOnly(), Qty: o.GetQty(), Price: o.GetPrice(),
		}, within)
	}
}

func bound(info *symv1.SymbolInfo, name string) float64 { return info.GetFilters()[name].GetValue() }

// draft puts a Submit on the instrument's grid: a buy goes down to it, a sell up, a quantity down.
func draft(s *tdv1.Submit, info *symv1.SymbolInfo) (*tdv1.Order, content) {
	o := &tdv1.Order{
		Uid: s.GetUid(), ClientOrderId: s.GetClientOrderId(), Side: s.GetSide(), OrderType: s.GetOrderType(),
		Status: tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW, Qty: s.GetQty(), Price: s.Price,
	}
	if step := bound(info, "qty_step"); step > 0 {
		o.Qty = decimal.SnapDown(o.Qty, step)
	}
	if tick := bound(info, "price_tick"); tick > 0 && s.Price != nil {
		if s.GetSide() == commonv1.Side_SIDE_SELL {
			o.Price = proto.Float64(decimal.SnapUp(s.GetPrice(), tick))
		} else {
			o.Price = proto.Float64(decimal.SnapDown(s.GetPrice(), tick))
		}
	}
	c := contentOf(o, info)
	c.rest = fmt.Sprint(s.GetTif(), s.GetReduceOnly(), s.QuoteQty != nil, s.GetQuoteQty(), s.GetParams()) // a map prints in order
	return o, c
}

func contentOf(o *tdv1.Order, info *symv1.SymbolInfo) content {
	on := func(v float64, step float64) string {
		if step > 0 {
			return fmt.Sprint(decimal.Steps(v, step))
		}
		return fmt.Sprint(v)
	}
	return content{
		uid: o.GetUid(), side: o.GetSide(), typ: o.GetOrderType(),
		qty: on(o.GetQty(), bound(info, "qty_step")), price: on(o.GetPrice(), bound(info, "price_tick")),
	}
}

// refuses is the local check, in the order of §14.5. Nothing has been sent, and nothing is published.
func (a *account) refuses(s *tdv1.Submit, o *tdv1.Order, info *symv1.SymbolInfo) (int32, string) {
	limit := s.GetOrderType() == commonv1.OrderType_ORDER_TYPE_LIMIT
	above := func(v float64, name string) bool { m := bound(info, name); return m > 0 && v > m }
	switch {
	case info.GetStatus() != symv1.SymbolStatus_SYMBOL_STATUS_TRADABLE:
		return codeInvalid, "the instrument is " + info.GetStatus().String()
	case s.GetSide() == commonv1.Side_SIDE_UNSPECIFIED, s.GetOrderType() == commonv1.OrderType_ORDER_TYPE_UNSPECIFIED:
		return codeInvalid, "no side or no order type"
	case limit && !(o.GetPrice() > 0):
		return codeInvalid, "a limit order needs a price"
	case s.QuoteQty != nil:
		return codeInvalid, "this exchange does not take quote_qty"
	case !(o.GetQty() > 0) || o.GetQty() < bound(info, "min_qty") || above(o.GetQty(), "max_qty"):
		return codeInvalid, "the quantity is outside the instrument's limits"
	case !a.venue.trades(info.GetUniversalTicker()):
		return codeNotTradable, "this exchange does not have " + info.GetUniversalTicker()
	}
	for _, k := range []string{"positionSide", "posSide", "positionIdx"} {
		if _, ok := s.GetParams()[k]; ok {
			return codeHedge, k + " is for an account in hedge mode"
		}
	}
	switch {
	case a.state != tdv1.AccountState_ACCOUNT_STATE_READY:
		return codeDegraded, a.reason
	case len(a.requests) == cap(a.requests):
		return codeBusy, "too many requests are waiting"
	}
	return 0, ""
}

func (a *account) remember(id string, r *request) {
	a.seen[id] = r
	a.order = append(a.order, id)
	for len(a.order) > remembered {
		old := a.order[0]
		a.order = a.order[1:]
		if a.orders[old] != nil { // it may still be asked for
			a.order = append(a.order, old)
			continue
		}
		delete(a.seen, old)
	}
}

// place sends an accepted order. The Report that names the instrument goes first (§14.4), and SUBMITTED with the order.
func (a *account) place(o *tdv1.Order, v venueOrder, within time.Duration) {
	a.mu.Lock()
	if a.first[o.GetUid()] == 0 {
		a.first[o.GetUid()] = time.Now().UnixNano()
		a.tell()
	}
	a.orders[v.ClientID] = o
	a.say(o, tdv1.OrderCause_ORDER_CAUSE_SUBMITTED, 0, "")
	a.mu.Unlock()
	a.requests <- func() {
		sent := time.Now()
		got, err := a.venue.place(v)
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.orders[v.ClientID] != o {
			return // the private connection was faster, and it has ended
		}
		no := (*refusal)(nil)
		switch {
		case err == nil:
			a.learn(&got, 0)
		case errors.As(err, &no):
			a.end(o, tdv1.OrderStatus_ORDER_STATUS_REJECTED, tdv1.OrderCause_ORDER_CAUSE_REJECTED, no.code, no.why)
		case o.GetStatus() == tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW:
			// It may be on the book. It is not sent again: when it can no longer arrive, the venue is asked (§14.6).
			o.Status = tdv1.OrderStatus_ORDER_STATUS_UNKNOWN
			a.say(o, tdv1.OrderCause_ORDER_CAUSE_OUTCOME_UNKNOWN, 0, err.Error())
			a.ask(v.ClientID, time.Until(sent.Add(within+skew)))
		}
	}
}

func (a *account) cancel(ids []string) (*tdv1.OrderReply, func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if slices.Contains(ids, "") {
		return refuse("", codeInvalid, "client_order_id is empty"), nil
	}
	for _, id := range ids {
		if a.orders[id] == nil {
			return refuse("", codeNotOpen, id+" is not open"), nil
		}
	}
	if len(a.requests) == cap(a.requests) {
		return refuse("", codeBusy, "too many requests are waiting"), nil
	}
	return &tdv1.OrderReply{Accepted: true}, func() {
		a.mu.Lock()
		var send []string
		for _, id := range ids {
			if o := a.orders[id]; o != nil && o.GetCancelSentNs() == 0 {
				o.CancelSentNs = time.Now().UnixNano()
				a.say(o, tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED, 0, "")
				send = append(send, id)
			}
		}
		a.mu.Unlock()
		a.requests <- func() {
			for _, id := range send {
				a.sendCancel(id)
			}
		}
	}
}

func (a *account) sendCancel(id string) {
	got, err := a.venue.cancel(id)
	a.mu.Lock()
	defer a.mu.Unlock()
	o := a.orders[id]
	if o == nil {
		return
	}
	no := (*refusal)(nil)
	switch {
	case err == nil:
		a.learn(&got, 0)
	case errors.As(err, &no):
		o.CancelSentNs = 0
		a.say(o, tdv1.OrderCause_ORDER_CAUSE_CANCEL_REJECTED, no.code, no.why)
	default:
		a.ask(id, validity+skew)
	}
}

// ask finds out what became of an order, after wait and until there is an answer. The caller holds mu.
func (a *account) ask(id string, wait time.Duration) {
	if a.asking[id] {
		return
	}
	a.asking[id] = true
	go func() {
		time.Sleep(wait)
		for since, late := time.Now(), false; ; time.Sleep(time.Second) {
			got, err := a.venue.query(id)
			a.mu.Lock()
			if err != nil {
				if !late && time.Since(since) > stuck {
					late = true
					a.lost++
					a.become(tdv1.AccountState_ACCOUNT_STATE_DEGRADED, "query_failed")
				}
				a.mu.Unlock()
				continue
			}
			delete(a.asking, id)
			switch o := a.orders[id]; {
			case o == nil: // the private connection said it
			case got == nil:
				a.end(o, tdv1.OrderStatus_ORDER_STATUS_REJECTED, tdv1.OrderCause_ORDER_CAUSE_REJECTED, codeNotPlaced, "the exchange does not have it")
			default:
				a.learn(got, tdv1.OrderCause_ORDER_CAUSE_RECONCILED)
				if open(got.Status) && o.GetCancelSentNs() != 0 { // the cancel did not get there
					o.CancelSentNs = 0
					a.say(o, tdv1.OrderCause_ORDER_CAUSE_RECONCILED, 0, "")
				}
			}
			if late {
				if a.lost--; a.lost == 0 && a.reason == "query_failed" {
					a.become(tdv1.AccountState_ACCOUNT_STATE_READY, "")
				}
			}
			a.mu.Unlock()
			return
		}
	}()
}

// ---------- td.view ----------

func (a *account) view(b []byte) *tdv1.ViewReply {
	q := &tdv1.ViewRequest{}
	err := proto.Unmarshal(b, q)
	a.mu.Lock()
	defer a.mu.Unlock()
	r := &tdv1.ViewReply{State: a.state, ReconciledAtNs: a.reconciled, Incarnation: a.incarnation, Seq: a.seq, CancelBatch: batch}
	switch x := q.GetReq().(type) {
	case *tdv1.ViewRequest_Recon:
		r.Reply = &tdv1.ViewReply_Recon{Recon: a.whole(tdv1.ReconReason_RECON_REASON_REQUESTED)}
	case *tdv1.ViewRequest_Leverage: // this exchange has none, which is an answer too
		r.Reply = &tdv1.ViewReply_Leverage{Leverage: &tdv1.LeverageInfo{Uid: x.Leverage.GetUid()}}
	default:
		r.Reply = &tdv1.ViewReply_Error{Error: &commonv1.Error{Code: "invalid", Message: fmt.Sprintf("not a view request (%v)", err)}}
	}
	return r
}

// whole is the account at this moment. It is marshalled before mu is given back, or copied where that is later.
func (a *account) whole(why tdv1.ReconReason) *tdv1.Recon {
	r := &tdv1.Recon{Incarnation: a.incarnation, Reason: why, AsOfNs: time.Now().UnixNano()}
	for _, o := range a.orders {
		r.OpenOrders = append(r.OpenOrders, proto.CloneOf(o))
	}
	for _, p := range a.positions {
		r.Positions = append(r.Positions, proto.CloneOf(p))
	}
	if a.balance != nil {
		r.Balances = []*tdv1.Balance{proto.CloneOf(a.balance)}
	}
	return r
}

// ---------- the private connection ----------

// follow keeps the private connection. It calls up after each recon.
func (a *account) follow(up func()) {
	why, wait := tdv1.ReconReason_RECON_REASON_INCARNATION, 100*time.Millisecond
	for {
		// First the connection, then the snapshot: what happens in between is in the channel (§14.9).
		events, err := a.venue.connect()
		if err == nil {
			err = a.recon(why)
		}
		if err != nil {
			a.mu.Lock()
			if a.state == tdv1.AccountState_ACCOUNT_STATE_UNSPECIFIED { // Start is still waiting
				a.reason = err.Error()
				a.tell()
			}
			a.mu.Unlock()
			time.Sleep(wait)
			wait = min(2*wait, 5*time.Second)
			continue
		}
		up()
		why, wait = tdv1.ReconReason_RECON_REASON_RECONNECT, 100*time.Millisecond
		for ev := range events {
			a.take(ev)
		}
		a.mu.Lock()
		a.become(tdv1.AccountState_ACCOUNT_STATE_DEGRADED, "stream_lost")
		a.mu.Unlock()
	}
}

// recon replaces the state with the venue's.
func (a *account) recon(why tdv1.ReconReason) error {
	s, err := a.venue.snapshot()
	if err != nil {
		return err
	}
	infos := map[string]*symv1.SymbolInfo{}
	for _, o := range s.Orders {
		infos[o.Ticker] = nil
	}
	for ticker := range s.Positions {
		infos[ticker] = nil
	}
	for ticker := range infos {
		if infos[ticker], err = a.syms.byTicker(ticker); err != nil {
			return fmt.Errorf("%s: %w", ticker, err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.covered = s.N
	there := map[string]bool{}
	for _, v := range s.Orders {
		there[v.ClientID] = true
		o := a.orders[v.ClientID]
		if o == nil {
			if r := a.seen[v.ClientID]; r != nil && r.ended {
				continue // it ended after the snapshot was taken
			}
			o = &tdv1.Order{
				Uid: infos[v.Ticker].GetUid(), ClientOrderId: v.ClientID, Side: commonv1.Side_SIDE_BUY,
				OrderType: commonv1.OrderType_ORDER_TYPE_LIMIT, Qty: v.Qty, Price: proto.Float64(v.Price), TdTsNs: time.Now().UnixNano(),
			}
			if v.Sell {
				o.Side = commonv1.Side_SIDE_SELL
			}
			a.orders[v.ClientID] = o
			a.remember(v.ClientID, &request{
				content: contentOf(o, infos[v.Ticker]), partial: true, reply: &tdv1.OrderReply{Accepted: true, ClientOrderId: v.ClientID},
			})
		}
		o.OrderId, o.Status, o.FilledQty, o.ExchTsNs = v.ID, v.Status, v.Filled, v.AtNs
	}
	for id, o := range a.orders {
		if there[id] || o.GetStatus() == tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW || a.asking[id] {
			continue
		}
		// It ended while nobody listened. Filled or cancelled, only the venue knows.
		o.Status = tdv1.OrderStatus_ORDER_STATUS_UNKNOWN
		a.ask(id, 0)
	}
	clear(a.positions)
	for ticker, p := range s.Positions {
		a.position(infos[ticker], p)
	}
	a.balance = &tdv1.Balance{Asset: s.Asset, Free: s.Cash}
	a.reconciled = time.Now().UnixNano()
	a.emit(&tdv1.AccountEvent{Event: &tdv1.AccountEvent_Recon{Recon: a.whole(why)}})
	if a.lost > 0 {
		a.become(tdv1.AccountState_ACCOUNT_STATE_DEGRADED, "query_failed")
	} else {
		a.become(tdv1.AccountState_ACCOUNT_STATE_READY, "")
	}
	return nil
}

func (a *account) position(info *symv1.SymbolInfo, p venuePosition) *tdv1.Position {
	size := p.Size
	if step := bound(info, "qty_step"); step > 0 {
		size = decimal.Snap(size, step)
	}
	out := &tdv1.Position{Uid: info.GetUid(), Size: size, EntryPrice: proto.Float64(p.Entry)}
	if size == 0 {
		delete(a.positions, info.GetUid())
	} else {
		a.positions[info.GetUid()] = out
	}
	return out
}

// take applies one event of the private connection.
func (a *account) take(ev venueEvent) {
	info, err := a.syms.byTicker(ev.Order.Ticker)
	if err != nil {
		log.Printf("an event of %s is dropped: %v", ev.Order.Ticker, err)
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if f := ev.Fill; f != nil { // also one that the snapshot covers: nobody has published it
		out := &tdv1.Fill{
			Uid: info.GetUid(), FillId: f.ID, OrderId: ev.Order.ID, ClientOrderId: ev.Order.ClientID, Side: commonv1.Side_SIDE_BUY,
			Price: f.Price, Qty: f.Qty, Liquidity: "taker", ExchTsNs: ev.Order.AtNs,
		}
		if ev.Order.Sell {
			out.Side = commonv1.Side_SIDE_SELL
		}
		if f.Maker {
			out.Liquidity = "maker"
		}
		a.emit(&tdv1.AccountEvent{Event: &tdv1.AccountEvent_Fill{Fill: out}})
	}
	if ev.N <= a.covered {
		return
	}
	a.learn(&ev.Order, 0)
	if ev.Fill == nil {
		return
	}
	a.emit(&tdv1.AccountEvent{Event: &tdv1.AccountEvent_PositionUpdate{PositionUpdate: &tdv1.PositionUpdate{Positions: []*tdv1.Position{a.position(info, ev.Position)}}}})
	if a.balance.GetFree() != ev.Cash {
		a.balance.Free = ev.Cash
		a.emit(&tdv1.AccountEvent{Event: &tdv1.AccountEvent_BalanceUpdate{BalanceUpdate: &tdv1.BalanceUpdate{Balances: []*tdv1.Balance{a.balance}}}})
	}
}
