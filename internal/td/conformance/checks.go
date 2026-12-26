//go:build unix

package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/internal/platform/conform"
)

const (
	codeDegraded  = int32(tdv1.RejectCode_REJECT_CODE_ACCOUNT_DEGRADED)
	codeHedge     = int32(tdv1.RejectCode_REJECT_CODE_HEDGE_MODE)
	codeInvalid   = int32(tdv1.RejectCode_REJECT_CODE_INVALID_ORDER)
	codeNotOpen   = int32(tdv1.RejectCode_REJECT_CODE_ORDER_NOT_OPEN)
	codeNotPlaced = int32(tdv1.RejectCode_REJECT_CODE_NOT_PLACED)
)

// ---------- asking ----------

// cid is a new client order id: 19 digits, as long as an SDK's. To a worker it is a string (E06-D033).
func (s *suite) cid() string {
	s.lastID = max(s.lastID+1, time.Now().UnixNano())
	id := strconv.FormatInt(s.lastID, 10)
	s.cids[id] = true
	return id
}

// buy is a limit order at price.
func (s *suite) buy(cid string, price float64) *tdv1.Submit {
	return &tdv1.Submit{
		SessionId: "c0ffee", Uid: s.uid(), Side: commonv1.Side_SIDE_BUY, OrderType: commonv1.OrderType_ORDER_TYPE_LIMIT,
		Qty: proto.Float64(s.cfg.Qty), Price: proto.Float64(price), Tif: commonv1.TimeInForce_TIME_IN_FORCE_GTC, ClientOrderId: cid,
	}
}

func (s *suite) request(what string, req *tdv1.OrderRequest) (*tdv1.OrderReply, string) {
	b, err := proto.Marshal(req)
	if err != nil {
		return nil, err.Error()
	}
	m, err := s.nc.Request(s.order, b, soon)
	if err != nil {
		return nil, what + ": td.order: " + err.Error()
	}
	r, err := conform.Decode[tdv1.OrderReply](m.Data)
	if err != nil {
		return nil, what + ": the reply is not an OrderReply"
	}
	if !r.GetAccepted() && (r.GetCode() < 101 || r.GetCode() > 119) {
		return nil, fmt.Sprintf("%s: refused with code %d (%s), and a local refusal is 101 to 119", what, r.GetCode(), r.GetReason())
	}
	return r, ""
}

func (s *suite) submit(what string, sub *tdv1.Submit) (*tdv1.OrderReply, string) {
	r, e := s.request(what, &tdv1.OrderRequest{Req: &tdv1.OrderRequest_Submit{Submit: sub}})
	if e == "" && r.GetClientOrderId() != sub.GetClientOrderId() {
		return nil, fmt.Sprintf("%s: the reply is about %q, not %q", what, r.GetClientOrderId(), sub.GetClientOrderId())
	}
	return r, e
}

func (s *suite) cancel(what, cid string) (*tdv1.OrderReply, string) {
	return s.request(what, &tdv1.OrderRequest{Req: &tdv1.OrderRequest_Cancel{Cancel: &tdv1.Cancel{SessionId: "c0ffee", Uid: s.uid(), ClientOrderId: cid}}})
}

func (s *suite) batch(what string, cids ...string) (*tdv1.OrderReply, string) {
	b := &tdv1.BatchCancel{}
	for _, c := range cids {
		b.Orders = append(b.Orders, &tdv1.BatchCancelOrder{ClientOrderId: c})
	}
	return s.request(what, &tdv1.OrderRequest{Req: &tdv1.OrderRequest_BatchCancel{BatchCancel: b}})
}

// want says how a reply is not the one that was due. Code 0 is accepted.
func want(what string, r *tdv1.OrderReply, code int32) string {
	switch {
	case code == 0 && !r.GetAccepted():
		return fmt.Sprintf("%s: refused with %d (%s), want accepted", what, r.GetCode(), r.GetReason())
	case code != 0 && r.GetAccepted():
		return fmt.Sprintf("%s: accepted, want %d", what, code)
	case r.GetCode() != code:
		return fmt.Sprintf("%s: code %d (%s), want %d", what, r.GetCode(), r.GetReason(), code)
	}
	return ""
}

func leverage(uid uint32) *tdv1.ViewRequest {
	return &tdv1.ViewRequest{Req: &tdv1.ViewRequest_Leverage{Leverage: &tdv1.LeverageRequest{Uid: uid}}}
}

func (s *suite) ask(req *tdv1.ViewRequest) (*tdv1.ViewReply, string) {
	b, err := proto.Marshal(req)
	if err != nil {
		return nil, err.Error()
	}
	m, err := s.nc.Request(s.view, b, soon)
	if err != nil {
		return nil, err.Error()
	}
	r, err := conform.Decode[tdv1.ViewReply](m.Data)
	switch {
	case err != nil:
		return nil, "the reply is not a ViewReply"
	case r.GetError() != nil:
		return nil, fmt.Sprintf("error %s: %s", r.GetError().GetCode(), r.GetError().GetMessage())
	case r.GetIncarnation() != s.life:
		return nil, fmt.Sprintf("incarnation %d, want %d", r.GetIncarnation(), s.life)
	}
	return r, ""
}

// recon asks for the whole state.
func (s *suite) recon() (*tdv1.ViewReply, string) {
	r, e := s.ask(&tdv1.ViewRequest{Req: &tdv1.ViewRequest_Recon{Recon: &tdv1.ReconRequest{}}})
	switch {
	case e != "":
		return nil, "ReconRequest: " + e
	case r.GetRecon() == nil:
		return nil, "ReconRequest was not answered with a Recon"
	case r.GetRecon().GetReason() != tdv1.ReconReason_RECON_REASON_REQUESTED:
		return nil, "the Recon of td.view does not have the reason REQUESTED"
	}
	return r, ""
}

func open(r *tdv1.Recon, cid string) *tdv1.Order {
	for _, o := range r.GetOpenOrders() {
		if o.GetClientOrderId() == cid {
			return o
		}
	}
	return nil
}

// reaches waits until the order has the status.
func (s *suite) reaches(cid string, st tdv1.OrderStatus) (event, string) {
	l := s.ledger()
	e, ok := l.find(s.cfg.Wait, func(e event) bool { return e.order().GetClientOrderId() == cid && e.order().GetStatus() == st })
	if !ok {
		return event{}, fmt.Sprintf("order %s did not become %s in %s: %s", cid, short(st), s.cfg.Wait, l.story(cid))
	}
	return e, ""
}

// rest places an order that stays on the book, and waits until it is there.
func (s *suite) rest() (string, string) {
	cid := s.cid()
	r, e := s.submit("Submit", s.buy(cid, s.cfg.Price))
	if e = firstOf(e, want("Submit", r, 0)); e != "" {
		return cid, e
	}
	_, e = s.reaches(cid, tdv1.OrderStatus_ORDER_STATUS_ACCEPTED)
	return cid, e
}

// cancelled cancels an order and waits until that is done.
func (s *suite) cancelled(cid string) string {
	r, e := s.cancel("Cancel", cid)
	if e = firstOf(e, want("Cancel", r, 0)); e != "" {
		return e
	}
	_, e = s.reaches(cid, tdv1.OrderStatus_ORDER_STATUS_CANCELLED)
	return e
}

func firstOf(s ...string) string {
	for _, x := range s {
		if x != "" {
			return x
		}
	}
	return ""
}

// ---------- the checks ----------

func (s *suite) checkView() string {
	r, e := s.recon()
	switch {
	case e != "":
		return e
	case r.GetState() != tdv1.AccountState_ACCOUNT_STATE_READY || r.GetReconciledAtNs() == 0:
		return fmt.Sprintf("after Start the state is %s and reconciled_at_ns %d", short(r.GetState()), r.GetReconciledAtNs())
	case r.GetCancelBatch() == 0:
		return "cancel_batch is 0: it is 1 without batch cancels, and otherwise how many the venue takes"
	case r.GetSeq() == 0:
		return "seq is 0: the Recon of Start is an event too"
	}
	if _, ok := s.ledger().find(soon, func(e event) bool {
		return e.GetRecon().GetReason() == tdv1.ReconReason_RECON_REASON_INCARNATION
	}); !ok {
		return "td.evt has no Recon with the reason INCARNATION"
	}
	if r, e = s.ask(leverage(s.uid())); e != "" {
		return "LeverageRequest: " + e
	} else if r.GetLeverage().GetUid() != s.uid() {
		return "LeverageRequest was not answered with the leverage of that uid"
	}
	return ""
}

func (s *suite) checkSubmit() (string, string) {
	before := time.Now().UnixNano()
	cid, e := s.rest()
	if e != "" {
		return cid, e
	}
	evs := s.ledger().of(cid)
	if u := evs[0].GetOrderUpdate(); u.GetCause() != tdv1.OrderCause_ORDER_CAUSE_SUBMITTED {
		return cid, fmt.Sprintf("the first event of an order is %s, want SUBMITTED: %s", short(u.GetCause()), s.ledger().story(cid))
	}
	o := evs[len(evs)-1].order()
	switch {
	case o.GetUid() != s.uid() || o.GetSide() != commonv1.Side_SIDE_BUY || o.GetOrderType() != commonv1.OrderType_ORDER_TYPE_LIMIT:
		return cid, fmt.Sprintf("the order is another one: %v", o)
	case !near(o.GetQty(), s.cfg.Qty) || !near(o.GetPrice(), s.cfg.Price):
		return cid, fmt.Sprintf("the order is %v at %v, sent %v at %v", o.GetQty(), o.GetPrice(), s.cfg.Qty, s.cfg.Price)
	case o.GetOrderId() == "":
		return cid, "an ACCEPTED order has no order_id"
	case o.GetFilledQty() != 0:
		return cid, fmt.Sprintf("the price %v does not rest: %v were filled", s.cfg.Price, o.GetFilledQty())
	}
	if !s.settle(soon, func(r *tdctlv1.Report) bool { return r.GetFirstSubmitNs()[s.uid()] >= before }) {
		return cid, "no Report with first_submit_ns of the instrument"
	}
	return cid, ""
}

// checkAlign: a buy goes down to the price grid, never up.
func (s *suite) checkAlign() string {
	cid := s.cid()
	r, e := s.submit("Submit off the price grid", s.buy(cid, s.cfg.Price+0.7*s.tick()))
	if e = firstOf(e, want("Submit off the price grid", r, 0)); e != "" {
		return e
	}
	ev, e := s.reaches(cid, tdv1.OrderStatus_ORDER_STATUS_ACCEPTED)
	if e != "" {
		return e
	}
	if p := ev.order().GetPrice(); !near(p, s.cfg.Price) {
		return fmt.Sprintf("a buy at %v went out at %v, want %v", s.cfg.Price+0.7*s.tick(), p, s.cfg.Price)
	}
	return s.cancelled(cid)
}

// submits is how often the worker said that it sent the order.
func (s *suite) submits(cid string) (n int) {
	for _, e := range s.ledger().of(cid) {
		if e.GetOrderUpdate().GetCause() == tdv1.OrderCause_ORDER_CAUSE_SUBMITTED {
			n++
		}
	}
	return n
}

// again sends an order that the worker has seen: the same is answered the same, another one is refused, and neither
// goes out.
func (s *suite) again(cid string, sent int) string {
	same := s.buy(cid, s.cfg.Price)
	same.SessionId, same.RecvWindowMs = "another", 1234 // not part of the content
	r, e := s.submit("the same Submit again", same)
	if e = firstOf(e, want("the same Submit again", r, 0)); e != "" {
		return e
	}
	for what, edit := range map[string]func(*tdv1.Submit){
		"quantity": func(o *tdv1.Submit) { o.Qty = proto.Float64(2 * s.cfg.Qty) },
		"price":    func(o *tdv1.Submit) { o.Price = proto.Float64(s.cfg.Price - 5*s.tick()) },
		"side":     func(o *tdv1.Submit) { o.Side = commonv1.Side_SIDE_SELL },
	} {
		o := s.buy(cid, s.cfg.Price)
		edit(o)
		what = "a Submit with a used client_order_id and another " + what
		r, e := s.submit(what, o)
		if e = firstOf(e, want(what, r, codeInvalid)); e != "" {
			return e
		}
	}
	time.Sleep(quiet)
	if n := s.submits(cid); n != sent {
		return fmt.Sprintf("the order was sent again: %s", s.ledger().story(cid))
	}
	return ""
}

func (s *suite) checkRepeat(resting string) string { return s.again(resting, 1) }

func (s *suite) checkReject() string {
	for _, c := range []struct {
		what string
		code int32
		edit func(*tdv1.Submit)
	}{
		{"a Submit without client_order_id", codeInvalid, func(o *tdv1.Submit) { o.ClientOrderId = "" }},
		{"a Submit of an unknown uid", codeInvalid, func(o *tdv1.Submit) { o.Uid += 1 << 20 }},
		{"a Submit without a side", codeInvalid, func(o *tdv1.Submit) { o.Side = commonv1.Side_SIDE_UNSPECIFIED }},
		{"a Submit without an order type", codeInvalid, func(o *tdv1.Submit) { o.OrderType = commonv1.OrderType_ORDER_TYPE_UNSPECIFIED }},
		{"a limit order without a price", codeInvalid, func(o *tdv1.Submit) { o.Price = nil }},
		{"a Submit without a quantity", codeInvalid, func(o *tdv1.Submit) { o.Qty = nil }},
		{"a Submit with positionSide", codeHedge, func(o *tdv1.Submit) { o.Params = map[string]string{"positionSide": "LONG"} }},
		{"a Submit with posSide", codeHedge, func(o *tdv1.Submit) { o.Params = map[string]string{"posSide": "long"} }},
	} {
		o := s.buy(s.cid(), s.cfg.Price)
		c.edit(o)
		if id := o.GetClientOrderId(); id != "" {
			s.ledger().expectSilence(id, c.what+" is refused in the reply, and nothing is published")
		}
		for _, what := range []string{c.what, c.what + ", again"} {
			r, e := s.submit(what, o)
			if e = firstOf(e, want(what, r, c.code)); e != "" {
				return e
			}
		}
	}
	return ""
}

// checkHalt: an instrument that is not tradable. The refusal is the answer to that client order id for good.
func (s *suite) checkHalt() string {
	set := func(st symbol.Status) string {
		if err := s.sym.Change(s.ticker, func(i *symbol.Info) { i.Status = st }); err != nil {
			return "SYM: " + err.Error()
		}
		time.Sleep(time.Second) // the notice, and the worker's question
		return ""
	}
	const what = "a Submit of an instrument that is not tradable"
	if e := set(symbol.Halted); e != "" {
		return e
	}
	o := s.buy(s.cid(), s.cfg.Price)
	s.ledger().expectSilence(o.GetClientOrderId(), "it was refused while the instrument was halted")
	r, e := s.submit(what, o)
	if e = firstOf(e, want(what, r, codeInvalid)); e != "" {
		set(symbol.Tradable)
		return e
	}
	if e := set(symbol.Tradable); e != "" {
		return e
	}
	if r, e = s.submit("the same Submit after the halt", o); firstOf(e, want("the same Submit after the halt", r, codeInvalid)) != "" {
		return firstOf(e, want("the same Submit after the halt", r, codeInvalid))
	}
	cid, e := s.rest()
	if e != "" {
		return "after the halt: " + e
	}
	return s.cancelled(cid)
}

func cancelRequested(e event) bool {
	return e.GetOrderUpdate().GetCause() == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED
}

// asked is the CANCEL_REQUESTED of an order, which leaves its status.
func (s *suite) asked(cid string) string {
	if _, ok := s.ledger().find(soon, func(e event) bool {
		return e.order().GetClientOrderId() == cid && cancelRequested(e)
	}); !ok {
		return fmt.Sprintf("no CANCEL_REQUESTED for %s: %s", cid, s.ledger().story(cid))
	}
	return ""
}

func (s *suite) checkCancel(resting string) string {
	if e := firstOf(s.cancelled(resting), s.asked(resting)); e != "" {
		return e
	}
	unknown := s.cid()
	s.ledger().expectSilence(unknown, "nobody placed it")
	for _, c := range []struct {
		what, cid string
		code      int32
	}{
		{"a Cancel of an order that ended", resting, codeNotOpen},
		{"a Cancel of an order nobody placed", unknown, codeNotOpen},
		{"a Cancel without client_order_id", "", codeInvalid},
	} {
		r, e := s.cancel(c.what, c.cid)
		if e = firstOf(e, want(c.what, r, c.code)); e != "" {
			return e
		}
	}
	return ""
}

func (s *suite) checkBatch() string {
	v, e := s.recon()
	if e != "" {
		return e
	}
	var cids []string
	for range 2 {
		cid, e := s.rest()
		if e != "" {
			return e
		}
		cids = append(cids, cid)
	}
	if v.GetCancelBatch() == 1 {
		r, e := s.batch("a BatchCancel where cancel_batch is 1", cids...)
		if e = firstOf(e, want("a BatchCancel where cancel_batch is 1", r, codeInvalid)); e != "" {
			return e
		}
		return firstOf(s.cancelled(cids[0]), s.cancelled(cids[1]))
	}
	for _, c := range []struct {
		what string
		cids []string
		code int32
	}{
		{"an empty BatchCancel", nil, codeInvalid},
		{"a BatchCancel with an empty client_order_id", []string{cids[0], ""}, codeInvalid},
		{"a BatchCancel with an order that is not open", []string{cids[0], s.cid()}, codeNotOpen},
	} {
		r, e := s.batch(c.what, c.cids...)
		if e = firstOf(e, want(c.what, r, c.code)); e != "" {
			return e
		}
	}
	time.Sleep(quiet)
	if slices.ContainsFunc(s.ledger().of(cids[0]), cancelRequested) {
		return "a refused BatchCancel cancelled one of its orders all the same: " + s.ledger().story(cids[0])
	}
	r, e := s.batch("BatchCancel", cids...)
	if e = firstOf(e, want("BatchCancel", r, 0)); e != "" {
		return e
	}
	for _, cid := range cids {
		if _, e := s.reaches(cid, tdv1.OrderStatus_ORDER_STATUS_CANCELLED); e != "" {
			return "BatchCancel: " + e
		}
		if e := s.asked(cid); e != "" {
			return "BatchCancel: " + e
		}
	}
	return ""
}

func (s *suite) checkFill() string {
	cid := s.cid()
	r, e := s.submit("Submit at the crossing price", s.buy(cid, s.cfg.Cross))
	if e = firstOf(e, want("Submit at the crossing price", r, 0)); e != "" {
		return e
	}
	ev, e := s.reaches(cid, tdv1.OrderStatus_ORDER_STATUS_FILLED)
	if e != "" {
		return e
	}
	if o := ev.order(); !near(o.GetFilledQty(), s.cfg.Qty) || o.AvgPrice == nil || o.GetAvgPrice() <= 0 {
		return fmt.Sprintf("a FILLED order has filled_qty %v and avg_price %v, of %v", o.GetFilledQty(), o.GetAvgPrice(), s.cfg.Qty)
	}
	filled := func() (sum float64) {
		l := s.ledger()
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, e := range l.events {
			if f := e.GetFill(); f.GetClientOrderId() == cid {
				sum += f.GetQty()
			}
		}
		return sum
	}
	for deadline := time.Now().Add(soon); !near(filled(), s.cfg.Qty); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return fmt.Sprintf("the Fills of the order add up to %v, want %v", filled(), s.cfg.Qty)
		}
	}
	if _, ok := s.ledger().find(soon, func(x event) bool {
		return x.at.After(ev.at.Add(-soon)) && (x.GetPositionUpdate() != nil || x.GetBalanceUpdate() != nil)
	}); !ok {
		return "no PositionUpdate or BalanceUpdate after a fill"
	}
	r, e = s.cancel("a Cancel of a filled order", cid)
	return firstOf(e, want("a Cancel of a filled order", r, codeNotOpen))
}

// checkUnknown: the venue does not answer. The order is not sent again, and in the end it is known what became of it.
func (s *suite) checkUnknown() string {
	o := s.buy(s.cid(), s.cfg.Price)
	o.RecvWindowMs = 1000
	cid := o.GetClientOrderId()
	if err := s.cfg.Lose(s.ctx, s.p.PID(), cid); err != nil {
		return "lose: " + err.Error()
	}
	r, e := s.submit("Submit", o)
	if e = firstOf(e, want("Submit", r, 0)); e != "" {
		return e
	}
	l := s.ledger()
	last := func() *tdv1.OrderUpdate {
		evs := l.of(cid)
		if len(evs) == 0 {
			return nil
		}
		return evs[len(evs)-1].GetOrderUpdate()
	}
	// PENDING_NEW is not a conclusion, nor is UNKNOWN. An event of the venue may come before the answer is missed.
	deadline := time.Now().Add(soon + s.cfg.Wait)
	for {
		switch st := last().GetOrder().GetStatus(); st {
		case tdv1.OrderStatus_ORDER_STATUS_UNSPECIFIED, tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW, tdv1.OrderStatus_ORDER_STATUS_NEW, tdv1.OrderStatus_ORDER_STATUS_UNKNOWN:
			if st == tdv1.OrderStatus_ORDER_STATUS_UNKNOWN {
				r, e := s.submit("the same Submit while the outcome is unknown", s.buy(cid, s.cfg.Price))
				if e = firstOf(e, want("the same Submit while the outcome is unknown", r, 0)); e != "" {
					return e
				}
			}
			if time.Now().After(deadline) {
				return fmt.Sprintf("the order has no conclusion after %s: %s", soon+s.cfg.Wait, l.story(cid))
			}
			time.Sleep(50 * time.Millisecond)
			continue
		}
		break
	}
	if n := s.submits(cid); n != 1 {
		return fmt.Sprintf("the order was sent %d times: %s", n, l.story(cid))
	}
	u := last()
	if u.GetOrder().GetStatus() == tdv1.OrderStatus_ORDER_STATUS_REJECTED {
		if u.GetCode() != codeNotPlaced {
			return fmt.Sprintf("an order the venue never had is REJECTED with code %d, want %d", u.GetCode(), codeNotPlaced)
		}
		return ""
	}
	if terminal(u.GetOrder().GetStatus()) {
		return ""
	}
	return s.cancelled(cid)
}

// checkSnapshot: what td.view says is what the events add up to.
func (s *suite) checkSnapshot() string {
	cid, e := s.rest()
	if e != "" {
		return e
	}
	for range 3 {
		v, e := s.recon()
		if e != "" {
			return e
		}
		if _, ok := s.ledger().find(soon, func(e event) bool { return e.GetSeq() >= v.GetSeq() }); !ok {
			return fmt.Sprintf("td.view says seq %d, and td.evt has not got there", v.GetSeq())
		}
		if open(v.GetRecon(), cid) == nil {
			return "the snapshot does not have the open order " + cid
		}
		if d := s.ledger().at(v.GetSeq()).diff(v.GetRecon()); d != "" {
			return fmt.Sprintf("at seq %d: %s", v.GetSeq(), d)
		}
	}
	return s.cancelled(cid)
}

func (s *suite) checkReconnect() string {
	kept, e := s.rest()
	if e != "" {
		return e
	}
	gone, e := s.rest()
	if e != "" {
		return e
	}
	l := s.ledger()
	l.mu.Lock()
	from := uint64(len(l.events))
	l.mu.Unlock()
	since := s.last().GetReconciledAtNs()
	state := func(st tdv1.AccountState) func(*tdctlv1.Report) bool {
		return func(r *tdctlv1.Report) bool { return r.GetState() == st }
	}
	if err := s.cfg.Disrupt(s.ctx, s.p.PID(), ""); err != nil {
		return "disrupt: " + err.Error()
	}
	if s.cfg.Restore != nil {
		if !s.settle(s.cfg.Wait, state(tdv1.AccountState_ACCOUNT_STATE_DEGRADED)) {
			return fmt.Sprintf("without its private events the worker still reports %s", short(s.last().GetState()))
		}
		if v, e := s.recon(); e != "" || v.GetState() != tdv1.AccountState_ACCOUNT_STATE_DEGRADED {
			return firstOf(e, "td.view does not say DEGRADED")
		}
		o := s.buy(s.cid(), s.cfg.Price)
		l.expectSilence(o.GetClientOrderId(), "it was refused while the account was DEGRADED")
		r, e := s.submit("a Submit while DEGRADED", o)
		if e = firstOf(e, want("a Submit while DEGRADED", r, codeDegraded)); e != "" {
			return e
		}
		r, e = s.cancel("a Cancel while DEGRADED", gone)
		if e = firstOf(e, want("a Cancel while DEGRADED", r, 0)); e != "" {
			return e
		}
		if err := s.cfg.Restore(s.ctx, s.p.PID(), ""); err != nil {
			return "restore: " + err.Error()
		}
	}
	rec, ok := l.find(s.cfg.Wait, func(e event) bool {
		return e.GetSeq() > from && e.GetRecon().GetReason() == tdv1.ReconReason_RECON_REASON_RECONNECT
	})
	if !ok {
		return "no Recon with the reason RECONNECT after the connection was back"
	}
	if open(rec.GetRecon(), kept) == nil {
		return "the Recon after the reconnect does not have the open order " + kept
	}
	if !s.settle(s.cfg.Wait, func(r *tdctlv1.Report) bool {
		return r.GetState() == tdv1.AccountState_ACCOUNT_STATE_READY && r.GetReconciledAtNs() > since
	}) {
		return "no Report with READY and a later reconciled_at_ns after the reconnect"
	}
	if s.cfg.Restore != nil {
		if _, e := s.reaches(gone, tdv1.OrderStatus_ORDER_STATUS_CANCELLED); e != "" {
			return "cancelled while DEGRADED: " + e
		}
	} else if e := s.cancelled(gone); e != "" {
		return e
	}
	if e := s.cancelled(kept); e != "" {
		return e
	}
	cid, e := s.rest()
	if e != "" {
		return e
	}
	return s.cancelled(cid)
}

// checkRestart: the next incarnation, after a crash, finds the orders of this one.
func (s *suite) checkRestart() string {
	cid, e := s.rest()
	if e != "" {
		return e
	}
	if e := s.respawn(); e != "" { // it kills the worker first
		return e
	}
	v, e := s.recon()
	if e != "" {
		return e
	}
	o := open(v.GetRecon(), cid)
	switch {
	case o == nil:
		return "the next incarnation does not have the open order " + cid + " under its client_order_id"
	case !near(o.GetQty(), s.cfg.Qty) || !near(o.GetPrice(), s.cfg.Price) || o.GetUid() != s.uid():
		return fmt.Sprintf("the order came back as another one: %v", o)
	}
	if e := s.again(cid, 0); e != "" {
		return "on the next incarnation: " + e
	}
	return s.cancelled(cid)
}
