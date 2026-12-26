package conformance

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/common/v1"
	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	workerv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/worker/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/contract/wire/frame"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/exchange/exchangetest"
	"github.com/BullionBear/mftiko/exchange/transport/fasthttp"
	"github.com/BullionBear/mftiko/internal/platform/natsx"
	"github.com/BullionBear/mftiko/internal/sym/symnats"
	"github.com/BullionBear/mftiko/internal/td/account"
	"github.com/BullionBear/mftiko/pkg/logger"
)

const (
	envWorker = "MFTIKO_TEST_TD_WORKER"
	envFault  = "MFTIKO_TEST_TD_FAULT"
)

// faults are what the worker can do wrong, the check that has to notice, and what it says.
var faults = []struct {
	fault, check, detail string
	also                 []string // checks before it that notice too
}{
	{"kind", CheckControl, "Hello.kind", nil},
	{"contracts", CheckControl, "no td.v1", nil},
	{"late_view", CheckControl, "between Init and Start", nil},
	{"early_order", CheckControl, "before Start has finished", nil},
	{"late_ready", CheckControl, "before a Report", nil},
	{"incarnation", CheckControl, "incarnation 1, want 7", nil},
	{"view_state", CheckView, "after Start the state is DEGRADED", nil},
	{"cancel_batch", CheckView, "cancel_batch is 0", nil},
	{"view_reason", CheckView, "reason REQUESTED", nil},
	{"no_first_recon", CheckView, "reason INCARNATION", nil},
	{"leverage", CheckView, "the leverage of that uid", nil},
	{"no_submitted", CheckSubmit, "want SUBMITTED", nil},
	{"no_accepted", CheckSubmit, "did not become ACCEPTED", nil},
	{"order_id", CheckSubmit, "no order_id", nil},
	{"first_submit", CheckSubmit, "first_submit_ns", nil},
	{"reply_id", CheckSubmit, "the reply is about", nil},
	{"round_up", CheckAlign, "want 90", nil},
	{"sent_twice", CheckRepeat, "sent again", nil},
	{"repeat_refused", CheckRepeat, "want accepted", nil},
	{"any_content", CheckRepeat, "and another", nil},
	{"unknown_code", CheckReject, "101 to 119", nil},
	{"other_code", CheckReject, "want 106", nil},
	{"hedge", CheckReject, "positionSide", nil},
	{"no_halt", CheckHalt, "not tradable", nil},
	{"forget_refusal", CheckHalt, "after the halt", nil},
	{"cancel_unknown", CheckCancel, "nobody placed", nil},
	{"cancel_ended", CheckCancel, "an order that ended", nil},
	{"no_cancel_requested", CheckCancel, "no CANCEL_REQUESTED", nil},
	{"batch_part", CheckBatch, "cancelled one of its orders all the same", nil},
	{"batch_of_one", CheckBatch, "where cancel_batch is 1", nil},
	{"batch_silent", CheckBatch, "did not become CANCELLED", nil},
	{"no_fills", CheckFill, "Fills of the order add up to 0", nil},
	{"avg_price", CheckFill, "avg_price", nil},
	{"resubmit_unknown", CheckUnknown, "sent 2 times", nil},
	{"no_conclusion", CheckUnknown, "no conclusion", nil},
	{"not_placed", CheckUnknown, "REJECTED with code 0", nil},
	{"snapshot_lacks", CheckSnapshot, "does not have the open order", nil},
	{"snapshot_old", CheckSnapshot, "at seq", nil},
	{"snapshot_balance", CheckSnapshot, "balance USDT", nil},
	{"always_ready", CheckReconnect, "still reports READY", nil},
	{"degraded_code", CheckReconnect, "want 102", nil},
	{"degraded_cancel", CheckReconnect, "a Cancel while DEGRADED", nil},
	{"no_reconnect_recon", CheckReconnect, "reason RECONNECT", nil},
	{"forget_id", CheckRestart, "under its client_order_id", nil},
	{"resend_after_restart", CheckRestart, "sent again", nil},
	{"seq_gap", CheckEvents, "want 5", nil},
	{"source", CheckEvents, "source is", nil},
	{"cause", CheckEvents, "do not go together", nil},
	{"cancel_status", CheckEvents, "does not change the status", nil},
	{"cancel_sent", CheckEvents, "cancel_sent_ns is not set", nil},
	{"back", CheckEvents, "back to", nil},
	{"alive_again", CheckEvents, "had ended", []string{CheckSnapshot}},
	{"nan", CheckEvents, "a number that is not one", nil},
	{"twice", CheckEvents, "published twice", nil},
	{"fill_twice", CheckEvents, "published twice", []string{CheckFill}},
	{"refused_event", CheckEvents, "refused in the reply", []string{CheckSnapshot}},
	{"beat", CheckBeat, "without a Beat", nil},
	{"outside", CheckNATS, "Publish Violation", nil},
	{"leak", CheckSecrets, "credential", nil},
	{"stop_cancels", CheckStop, "Stop took the open order", nil},
	{"exit_code", CheckStop, "exit code 3", nil},
	{"sigterm", CheckSignal, "still running", nil},
	{"eof", CheckEOF, "still running", nil},
	{"bad_init", CheckBadInit, "Done(INIT, false)", nil},
}

// ---------- the built-in worker, and one fault ----------

// bent is what goes wrong in this process.
type bent struct {
	fault string
	life  uint64

	mu      sync.Mutex
	bus     bus
	last    uint64 // the worker's own seq
	skip    uint64 // events that were dropped or added, for the seq that goes out
	added   uint64
	seen    map[string]*tdv1.Order // the last state published of an order
	sent    map[string]bool        // the Submits that were accepted
	refused map[string]bool
	order   func([]byte) []byte // td.order
	evt     string
	beats   int
	started bool // Done(START) went out
	eof     bool // fd 3 was closed
	state   tdv1.AccountState
}

// runWorker is mftiko-td-account as its main wires it, for the venue "Fake".
func runWorker() int {
	life, _ := strconv.ParseUint(os.Getenv("MFTIKO_INCARNATION"), 10, 32)
	b := &bent{fault: os.Getenv(envFault), life: life, seen: map[string]*tdv1.Order{}, sent: map[string]bool{}, refused: map[string]bool{}}
	log := logger.NewWithWriter("mftiko-td-account", "test", "test", os.Stderr)
	kind := exchangetest.NewAccountVenue(exchangetest.AccountOptions{Key: testKey}).Kind("Fake")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	if b.fault == "sigterm" {
		stop()
		signal.Ignore(syscall.SIGTERM)
		ctx = context.Background()
	}
	defer stop()
	inc := uint32(life)
	if b.fault == "source" {
		inc = 1
	}
	code := account.Serve(ctx, &ctl{f: os.NewFile(3, "ctl"), b: b}, account.ServeConfig{
		Kinds:       func(n string) (exchange.AccountKind, bool) { return kind, n == "Fake" },
		Doer:        fasthttp.New(nil, fasthttp.Options{}),
		WorkerKey:   os.Getenv("MFTIKO_WORKER_KEY"),
		Incarnation: inc,
		Validity:    time.Second,
		ClockSkew:   100 * time.Millisecond,
		Connect: func(ctx context.Context, c *tdctlv1.NatsCredentials, venue string) (*account.Env, error) {
			if b.fault == "leak" {
				fmt.Fprintln(os.Stderr, "connecting with", c.GetSeed())
			}
			nc, err := natsx.Connect(os.Getenv("MFTIKO_NATS_URL"), natsx.Options{
				Name: "td", InboxPrefix: c.GetInboxPrefix(), UserJWT: c.GetUserJwt(), Seed: c.GetSeed(),
			})
			if err != nil {
				return nil, err
			}
			ins, err := symnats.OpenRemote(ctx, nc, []symnats.Table{{Venue: venue, Category: symbol.Perp}}, symnats.RemoteOptions{Log: log})
			if err != nil {
				nc.Close()
				return nil, err
			}
			b.bus = bus{ctx: ctx, nc: nc}
			if b.fault == "outside" {
				nc.Publish("td.evt.conform.1", []byte("x")) //nolint:errcheck // refused later
			}
			return &account.Env{Bus: b, Instruments: table{ins, b}, Close: func() { ins.Close(); nc.Close() }}, nil
		},
		RetryAfter: 50 * time.Millisecond, RetryMax: 200 * time.Millisecond,
		Log: &log, Release: "test",
	})
	switch b.fault {
	case "exit_code":
		return 3
	case "eof":
		if b.eof {
			select {}
		}
	}
	return code
}

type table struct {
	account.Instruments
	b *bent
}

func (t table) GetByUID(ctx context.Context, uid uint32, inactive bool) (*symbol.Info, error) {
	i, err := t.Instruments.GetByUID(ctx, uid, inactive)
	if err == nil && t.b.fault == "no_halt" {
		c := *i
		c.Status = symbol.Tradable
		return &c, nil
	}
	return i, err
}

type bus struct {
	ctx context.Context
	nc  *natsx.Conn
}

func (b bus) respond(subject string, h func([]byte) []byte) (func(), error) {
	sub, err := b.nc.Subscribe(b.ctx, subject, "", func(m natsx.Msg) {
		if m.Reply != "" {
			b.nc.Publish(m.Reply, h(append([]byte(nil), m.Data...))) //nolint:errcheck // the asker times out
		}
	})
	if err != nil {
		return nil, err
	}
	return func() { sub.Unsubscribe() }, nil //nolint:errcheck // gone with the connection
}

// ---------- td.evt ----------

func (b *bent) Publish(subject string, data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.evt = subject
	ev := &tdv1.AccountEvent{}
	if err := proto.Unmarshal(data, ev); err != nil {
		return err
	}
	b.last = ev.GetSeq()
	for i, e := range b.event(ev) {
		if i > 0 {
			b.added++
		}
		e.Seq = b.last - b.skip + b.added
		if b.fault == "seq_gap" && b.last >= 5 {
			e.Seq++
		}
		out, err := proto.Marshal(e)
		if err != nil {
			return err
		}
		if err := b.bus.nc.Publish(subject, out); err != nil {
			return err
		}
	}
	return nil
}

func with(ev *tdv1.AccountEvent, cause tdv1.OrderCause, o *tdv1.Order) *tdv1.AccountEvent {
	return &tdv1.AccountEvent{Seq: ev.Seq, Source: ev.Source, Event: &tdv1.AccountEvent_OrderUpdate{OrderUpdate: &tdv1.OrderUpdate{Cause: cause, Order: o}}}
}

// event is what is published in place of ev.
func (b *bent) event(ev *tdv1.AccountEvent) []*tdv1.AccountEvent {
	drop := func() []*tdv1.AccountEvent { b.skip++; return nil }
	u, r, f := ev.GetOrderUpdate(), ev.GetRecon(), ev.GetFill()
	if o := u.GetOrder(); o != nil {
		b.seen[o.GetClientOrderId()] = proto.CloneOf(o)
	}
	cause, status := u.GetCause(), u.GetOrder().GetStatus()
	switch b.fault {
	case "no_first_recon":
		if r.GetReason() == tdv1.ReconReason_RECON_REASON_INCARNATION {
			r.Reason = tdv1.ReconReason_RECON_REASON_RECONNECT
		}
	case "no_reconnect_recon":
		if r.GetReason() == tdv1.ReconReason_RECON_REASON_RECONNECT {
			return drop()
		}
	case "forget_id":
		if b.life > firstLife {
			forget(r)
		}
	case "no_submitted":
		if cause == tdv1.OrderCause_ORDER_CAUSE_SUBMITTED {
			return drop()
		}
	case "no_accepted":
		if cause == tdv1.OrderCause_ORDER_CAUSE_ACCEPTED {
			return drop()
		}
	case "order_id":
		if u != nil {
			u.Order.OrderId = ""
		}
	case "no_cancel_requested":
		if cause == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED {
			return drop()
		}
	case "no_fills":
		if f != nil {
			return drop()
		}
	case "avg_price":
		if u != nil {
			u.Order.AvgPrice = nil
		}
	case "no_conclusion":
		if u.GetCode() == codeNotPlaced {
			return drop()
		}
	case "not_placed":
		if u.GetCode() == codeNotPlaced {
			u.Code = 0
		}
	case "resubmit_unknown":
		if cause == tdv1.OrderCause_ORDER_CAUSE_OUTCOME_UNKNOWN {
			o := proto.CloneOf(u.Order)
			o.Status = tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW
			return []*tdv1.AccountEvent{ev, with(ev, tdv1.OrderCause_ORDER_CAUSE_SUBMITTED, o)}
		}
	case "cause":
		if cause == tdv1.OrderCause_ORDER_CAUSE_ACCEPTED {
			u.Cause = tdv1.OrderCause_ORDER_CAUSE_ACKNOWLEDGED
		}
	case "cancel_status":
		if cause == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED {
			u.Order.Status = tdv1.OrderStatus_ORDER_STATUS_UNKNOWN
		}
	case "cancel_sent":
		if cause == tdv1.OrderCause_ORDER_CAUSE_CANCEL_REQUESTED {
			u.Order.CancelSentNs = 0
		}
	case "back":
		if status == tdv1.OrderStatus_ORDER_STATUS_PARTIALLY_FILLED {
			o := proto.CloneOf(u.Order)
			o.FilledQty /= 2
			return []*tdv1.AccountEvent{ev, with(ev, cause, o)}
		}
	case "alive_again":
		if status == tdv1.OrderStatus_ORDER_STATUS_CANCELLED {
			o := proto.CloneOf(u.Order)
			o.Status = tdv1.OrderStatus_ORDER_STATUS_ACCEPTED
			return []*tdv1.AccountEvent{ev, with(ev, tdv1.OrderCause_ORDER_CAUSE_ACCEPTED, o)}
		}
	case "nan":
		if terminal(status) {
			u.Order.AvgPrice = proto.Float64(math.NaN())
		}
	case "twice":
		if cause == tdv1.OrderCause_ORDER_CAUSE_ACCEPTED {
			return []*tdv1.AccountEvent{ev, proto.CloneOf(ev)}
		}
	case "fill_twice":
		if f != nil {
			return []*tdv1.AccountEvent{ev, proto.CloneOf(ev)}
		}
	}
	return []*tdv1.AccountEvent{ev}
}

func forget(r *tdv1.Recon) {
	for _, o := range r.GetOpenOrders() {
		o.ClientOrderId = ""
	}
}

// say publishes that the order went out, once more.
func (b *bent) say(cid string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.added++
	ev := with(&tdv1.AccountEvent{
		Seq: b.last - b.skip + b.added, Source: &commonv1.WorkerRef{Key: os.Getenv("MFTIKO_WORKER_KEY"), Incarnation: uint32(b.life)},
	}, tdv1.OrderCause_ORDER_CAUSE_SUBMITTED, &tdv1.Order{
		Uid: 1001, ClientOrderId: cid, Side: commonv1.Side_SIDE_BUY, OrderType: commonv1.OrderType_ORDER_TYPE_LIMIT,
		Status: tdv1.OrderStatus_ORDER_STATUS_PENDING_NEW, Qty: 0.002, Price: proto.Float64(90),
	})
	if out, err := proto.Marshal(ev); err == nil {
		b.bus.nc.Publish(b.evt, out) //nolint:errcheck // shows as a hole in seq
	}
}

// ---------- td.order and td.view ----------

func (b *bent) Respond(subject string, h func([]byte) []byte) (func(), error) {
	if strings.HasPrefix(subject, "td.order.") {
		b.order = h
		return b.bus.respond(subject, b.submit)
	}
	switch b.fault {
	case "early_order":
		if _, err := b.bus.respond(strings.Replace(subject, "td.view.", "td.order.", 1), func([]byte) []byte { return nil }); err != nil {
			return nil, err
		}
	case "late_view":
		return func() {}, nil
	}
	view := func(req []byte) []byte { return b.view(h, req) }
	return b.bus.respond(subject, view)
}

func reply(r *tdv1.OrderReply) []byte { out, _ := proto.Marshal(r); return out }

func (b *bent) submit(req []byte) []byte {
	q := &tdv1.OrderRequest{}
	if err := proto.Unmarshal(req, q); err != nil {
		return b.order(req)
	}
	s, c, batch := q.GetSubmit(), q.GetCancel(), q.GetBatchCancel()
	cid := s.GetClientOrderId()
	yes := reply(&tdv1.OrderReply{Accepted: true, ClientOrderId: cid})
	again := s != nil && b.sent[cid]
	switch {
	case b.fault == "round_up" && s != nil && !onGrid(s.GetPrice(), 0.1):
		s.Price = proto.Float64(math.Ceil(s.GetPrice()*10) / 10)
	case b.fault == "sent_twice" && again, b.fault == "resend_after_restart" && s != nil && b.life > firstLife && s.GetRecvWindowMs() != 0:
		b.say(cid)
	case b.fault == "repeat_refused" && again:
		return reply(&tdv1.OrderReply{Code: codeInvalid, Reason: "seen", ClientOrderId: cid})
	case b.fault == "any_content" && again:
		return yes
	case b.fault == "hedge" && s != nil:
		s.Params = nil
	case b.fault == "forget_refusal" && b.refused[cid] && !again && cid != "" && whole(s):
		return yes
	case b.fault == "cancel_unknown" && c.GetClientOrderId() != "" && b.known(c.GetClientOrderId()) == nil,
		b.fault == "cancel_ended" && terminal(b.known(c.GetClientOrderId()).GetStatus()):
		return reply(&tdv1.OrderReply{Accepted: true, ClientOrderId: c.GetClientOrderId()})
	case b.fault == "batch_part" && len(batch.GetOrders()) == 2 && b.known(batch.Orders[1].GetClientOrderId()) == nil:
		one, _ := proto.Marshal(&tdv1.OrderRequest{Req: &tdv1.OrderRequest_Cancel{Cancel: &tdv1.Cancel{Uid: 1001, ClientOrderId: batch.Orders[0].GetClientOrderId()}}})
		b.order(one)
	case b.fault == "batch_silent" && len(batch.GetOrders()) == 2 && b.known(batch.Orders[1].GetClientOrderId()) != nil:
		return reply(&tdv1.OrderReply{Accepted: true})
	case b.fault == "degraded_cancel" && c != nil && b.degraded():
		return reply(&tdv1.OrderReply{Code: codeDegraded, ClientOrderId: c.GetClientOrderId()})
	}
	req, _ = proto.Marshal(q)
	r := &tdv1.OrderReply{}
	if proto.Unmarshal(b.order(req), r) != nil {
		return nil
	}
	if s != nil && r.GetAccepted() {
		b.sent[cid] = true
	}
	if s != nil && !r.GetAccepted() {
		if b.fault == "refused_event" && cid != "" && !again && !b.refused[cid] {
			b.say(cid)
		}
		b.refused[cid] = true
	}
	switch {
	case b.fault == "reply_id":
		r.ClientOrderId = "another"
	case b.fault == "unknown_code" && !r.GetAccepted() && !again:
		r.Code = 400
	case b.fault == "other_code" && r.GetCode() == codeInvalid && s != nil && !again:
		r.Code = 105
	case b.fault == "degraded_code" && r.GetCode() == codeDegraded:
		r.Code = codeInvalid
	}
	return reply(r)
}

func (b *bent) known(cid string) *tdv1.Order {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.seen[cid]
}

func (b *bent) degraded() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == tdv1.AccountState_ACCOUNT_STATE_DEGRADED
}

// whole is a Submit that has everything it needs.
func whole(s *tdv1.Submit) bool {
	return s.GetUid() == 1001 && s.GetSide() != 0 && s.GetOrderType() != 0 && s.Price != nil && s.Qty != nil && len(s.GetParams()) == 0
}

func (b *bent) view(h func([]byte) []byte, req []byte) []byte {
	r := &tdv1.ViewReply{}
	if proto.Unmarshal(h(req), r) != nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	r.Seq += b.added - b.skip
	switch b.fault {
	case "incarnation":
		r.Incarnation = 1
	case "source":
		r.Incarnation = uint32(b.life)
		if r.GetRecon() != nil {
			r.GetRecon().Incarnation = uint32(b.life)
		}
	case "view_state":
		r.State = tdv1.AccountState_ACCOUNT_STATE_DEGRADED
	case "cancel_batch":
		r.CancelBatch = 0
	case "batch_of_one":
		r.CancelBatch = 1
	case "view_reason":
		if r.GetRecon() != nil {
			r.GetRecon().Reason = tdv1.ReconReason_RECON_REASON_RECONNECT
		}
	case "leverage":
		if r.GetLeverage() != nil {
			r.GetLeverage().Uid = 1
		}
	case "snapshot_lacks":
		if r.GetRecon() != nil {
			r.GetRecon().OpenOrders = nil
		}
	case "snapshot_old":
		if len(r.GetRecon().GetOpenOrders()) > 0 {
			r.Seq--
		}
	case "snapshot_balance":
		if len(r.GetRecon().GetBalances()) > 0 {
			r.GetRecon().Balances[0].Free--
		}
	case "forget_id":
		if b.life > firstLife {
			forget(r.GetRecon())
		}
	case "seq_gap":
		if r.Seq >= 5 {
			r.Seq++
		}
	}
	out, _ := proto.Marshal(r)
	return out
}

// ---------- fd 3 ----------

// ctl is the worker's end of fd 3 with the frames it writes and reads bent.
type ctl struct {
	f   *os.File
	b   *bent
	in  *bufio.Reader
	buf bytes.Buffer
	mu  sync.Mutex
}

func (c *ctl) Close() error { return c.f.Close() }

// Read hands on whole frames, so that a Stop can be seen before the worker has it.
func (c *ctl) Read(p []byte) (int, error) {
	if c.buf.Len() == 0 {
		if c.in == nil {
			c.in = bufio.NewReader(c.f)
		}
		m := &workerv1.WorkerDown{}
		if err := frame.NewReader(c.in).Read(m); err != nil {
			c.b.eof = true
			return 0, err
		}
		if m.GetStop() != nil && c.b.fault == "stop_cancels" {
			c.b.cancelAll()
		}
		if err := frame.NewWriter(&c.buf).Write(m); err != nil {
			return 0, err
		}
	}
	return c.buf.Read(p)
}

func (b *bent) cancelAll() {
	b.mu.Lock()
	var cids []string
	for id, o := range b.seen {
		if !terminal(o.GetStatus()) {
			cids = append(cids, id)
		}
	}
	b.mu.Unlock()
	for _, id := range cids {
		req, _ := proto.Marshal(&tdv1.OrderRequest{Req: &tdv1.OrderRequest_Cancel{Cancel: &tdv1.Cancel{Uid: 1001, ClientOrderId: id}}})
		b.order(req)
	}
	time.Sleep(300 * time.Millisecond)
}

func (c *ctl) Write(p []byte) (int, error) {
	m := &workerv1.WorkerUp{}
	if err := frame.NewReader(bytes.NewReader(p)).Read(m); err != nil {
		return 0, fmt.Errorf("a write is not one frame: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.b.up(m) {
		return len(p), nil
	}
	if err := frame.NewWriter(writerOnly{c.f}).Write(m); err != nil {
		return 0, err
	}
	return len(p), nil
}

type writerOnly struct{ io.Writer }

// up bends one frame, and says whether to send it.
func (b *bent) up(m *workerv1.WorkerUp) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rep := m.GetReport(); rep != nil {
		r := &tdctlv1.Report{}
		if proto.Unmarshal(rep.GetPayload(), r) == nil {
			if r.GetState() != tdv1.AccountState_ACCOUNT_STATE_UNSPECIFIED {
				b.state = r.GetState()
			}
			switch b.fault {
			case "late_ready":
				if !b.started && b.state == tdv1.AccountState_ACCOUNT_STATE_READY {
					return false
				}
			case "always_ready":
				if r.GetState() == tdv1.AccountState_ACCOUNT_STATE_DEGRADED {
					return false
				}
			case "first_submit":
				r.FirstSubmitNs = nil
			}
			rep.Payload, _ = proto.Marshal(r)
		}
	}
	if d := m.GetDone(); d.GetVerb() == workerv1.Verb_VERB_START {
		b.started = true
	}
	switch b.fault {
	case "kind":
		if h := m.GetHello(); h != nil {
			h.Kind = "conn"
		}
	case "contracts":
		if h := m.GetHello(); h != nil {
			h.Contracts = slices.DeleteFunc(h.Contracts, func(c string) bool { return c == "td.v1" })
		}
	case "beat":
		if m.GetBeat() != nil {
			b.beats++
			return b.beats == 1 || b.beats > 5
		}
	case "bad_init":
		if d := m.GetDone(); d != nil && d.GetVerb() == workerv1.Verb_VERB_INIT {
			d.Ok = true
		}
	}
	return true
}
