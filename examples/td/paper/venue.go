package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
)

// venue is a simulated exchange with one account on it. This file is what an author replaces: the rest of the example
// only knows the methods below.
//
// Each ticker has one price. An order that reaches it fills at once and whole, any other rests until the price comes
// to it. Profit is counted as for a linear contract. There are no fees and no margin.
//
// The account is in one file, so that it outlives the worker, as an account on a real exchange does. Two more files
// next to it are how an operator, or the conformance suite, disturbs the exchange:
//
//	{state}.down    while it exists, the private connection is cut and cannot be made
//	{state}.lose    client order ids, one a line, whose orders are taken without an answer
type venue struct {
	path    string
	walk    float64
	latency time.Duration

	mu     sync.Mutex
	acct   venueAccount
	stream chan venueEvent // the private connection; nil when nobody is connected
}

type venueAccount struct {
	N         uint64                   `json:"n"` // counts the changes
	Prices    map[string]float64       `json:"prices"`
	Orders    []*venueOrder            `json:"orders"` // the open ones, and the last that ended
	Positions map[string]venuePosition `json:"positions"`
	Asset     string                   `json:"asset"`
	Cash      float64                  `json:"cash"`
}

type venueOrder struct {
	ID         string           `json:"id"`
	ClientID   string           `json:"client_id"`
	Ticker     string           `json:"ticker"`
	Sell       bool             `json:"sell"`
	Market     bool             `json:"market"`
	PostOnly   bool             `json:"post_only"`
	Immediate  bool             `json:"immediate"` // IOC and FOK, which are the same where nothing fills in part
	ReduceOnly bool             `json:"reduce_only"`
	Qty        float64          `json:"qty"`
	Price      float64          `json:"price"`
	Filled     float64          `json:"filled"`
	AvgPrice   float64          `json:"avg_price"`
	Status     tdv1.OrderStatus `json:"status"`
	AtNs       int64            `json:"at_ns"`
}

type venuePosition struct {
	Size  float64 `json:"size"` // negative is short
	Entry float64 `json:"entry"`
}

type venueFill struct {
	ID         string
	Price, Qty float64
	Maker      bool
}

// venueEvent is one message of the private connection: an order as it is now, and with a fill the position and the
// cash as they are now.
type venueEvent struct {
	N        uint64
	Order    venueOrder
	Fill     *venueFill
	Position venuePosition
	Cash     float64
}

// refusal is an answer that says no. Any other error means that nobody knows what the exchange did.
type refusal struct {
	code int32
	why  string
}

func (r *refusal) Error() string { return fmt.Sprintf("%d: %s", r.code, r.why) }

var (
	errNoAnswer = errors.New("no answer")
	errDown     = errors.New("the private connection cannot be made")
)

// keepEnded is how many orders can still be asked about after they ended.
const keepEnded = 1000

func openVenue(p params) (*venue, error) {
	v := &venue{path: p.State, walk: p.Walk, latency: time.Duration(p.LatencyMs) * time.Millisecond}
	b, err := os.ReadFile(p.State)
	switch {
	case errors.Is(err, os.ErrNotExist):
		v.acct = venueAccount{Asset: p.Asset, Cash: p.Cash}
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(b, &v.acct); err != nil {
			return nil, fmt.Errorf("%s: %w", p.State, err)
		}
	}
	if v.acct.Prices == nil {
		v.acct.Prices = map[string]float64{}
	}
	if v.acct.Positions == nil {
		v.acct.Positions = map[string]venuePosition{}
	}
	for ticker, price := range p.Prices { // the account's own price goes on from where it was
		if v.acct.Prices[ticker] == 0 {
			v.acct.Prices[ticker] = price
		}
	}
	if err := v.save(); err != nil {
		return nil, err
	}
	go v.live()
	return v, nil
}

func (v *venue) save() error {
	b, err := json.Marshal(&v.acct)
	if err != nil {
		return err
	}
	if err := os.WriteFile(v.path+".tmp", b, 0o600); err != nil {
		return err
	}
	return os.Rename(v.path+".tmp", v.path)
}

func (v *venue) down() bool { _, err := os.Stat(v.path + ".down"); return err == nil }

func (v *venue) loses(id string) bool {
	b, _ := os.ReadFile(v.path + ".lose")
	return slices.Contains(strings.Fields(string(b)), id)
}

// live moves the prices, and cuts the connection when it is told to.
func (v *venue) live() {
	next := time.Now().Add(time.Second)
	for range time.Tick(20 * time.Millisecond) {
		v.mu.Lock()
		if v.stream != nil && v.down() {
			close(v.stream)
			v.stream = nil
		}
		if v.walk > 0 && time.Now().After(next) {
			next = time.Now().Add(time.Second)
			for ticker, price := range v.acct.Prices {
				v.acct.Prices[ticker] = max(price+v.walk*float64(rand.IntN(3)-1), v.walk)
			}
			for _, o := range v.acct.Orders {
				if open(o.Status) && v.reaches(o) {
					v.fill(o, o.Price, true)
				}
			}
		}
		v.mu.Unlock()
	}
}

func open(s tdv1.OrderStatus) bool { return s == tdv1.OrderStatus_ORDER_STATUS_ACCEPTED }

func (v *venue) reaches(o *venueOrder) bool {
	price := v.acct.Prices[o.Ticker]
	return o.Market || !o.Sell && o.Price >= price || o.Sell && o.Price <= price
}

// changed keeps the account and tells the private connection. The caller holds mu.
func (v *venue) changed(o *venueOrder, f *venueFill) {
	v.acct.N++
	if err := v.save(); err != nil {
		fmt.Fprintln(os.Stderr, "the account was not saved:", err)
	}
	if v.stream == nil {
		return
	}
	select {
	case v.stream <- venueEvent{N: v.acct.N, Order: *o, Fill: f, Position: v.acct.Positions[o.Ticker], Cash: v.acct.Cash}:
	default: // a reader that is this slow is cut off
		close(v.stream)
		v.stream = nil
	}
}

func (v *venue) fill(o *venueOrder, price float64, maker bool) {
	qty := o.Qty
	if o.Sell {
		qty = -qty
	}
	p := v.acct.Positions[o.Ticker]
	switch next := p.Size + qty; {
	case p.Size*qty >= 0: // more of the same
		p.Entry = (p.Entry*p.Size + price*qty) / next
	case p.Size*next >= 0: // less of it
		v.acct.Cash += -qty * (price - p.Entry)
	default: // the other way round
		v.acct.Cash += p.Size * (price - p.Entry)
		p.Entry = price
	}
	p.Size += qty
	v.acct.Positions[o.Ticker] = p
	o.Filled, o.AvgPrice, o.Status, o.AtNs = o.Qty, price, tdv1.OrderStatus_ORDER_STATUS_FILLED, time.Now().UnixNano()
	v.changed(o, &venueFill{ID: "f" + o.ID, Price: price, Qty: o.Qty, Maker: maker})
}

// ---------- what a worker needs of an exchange ----------

// trades says whether the exchange has the ticker.
func (v *venue) trades(ticker string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.acct.Prices[ticker] > 0
}

// place sends an order and returns it as the exchange has it.
func (v *venue) place(o venueOrder) (venueOrder, error) {
	time.Sleep(v.latency)
	lost := v.loses(o.ClientID)
	v.mu.Lock()
	defer v.mu.Unlock()
	size := v.acct.Positions[o.Ticker].Size
	switch crosses := v.reaches(&o); {
	case v.byClientID(o.ClientID) != nil:
		return o, &refusal{1001, "the client order id was used before"}
	case o.PostOnly && crosses:
		return o, &refusal{1002, "a post-only order would fill at once"}
	case o.ReduceOnly && (size == 0 || size > 0 != o.Sell || o.Qty > max(size, -size)):
		return o, &refusal{1003, "a reduce-only order would not reduce the position"}
	}
	o.ID, o.AtNs = strconv.FormatUint(v.acct.N+1, 10), time.Now().UnixNano()
	kept := &o
	v.acct.Orders = append(v.acct.Orders, kept)
	switch {
	case v.reaches(kept):
		v.fill(kept, v.acct.Prices[o.Ticker], false)
	case o.Immediate:
		kept.Status = tdv1.OrderStatus_ORDER_STATUS_EXPIRED
		v.changed(kept, nil)
	default:
		kept.Status = tdv1.OrderStatus_ORDER_STATUS_ACCEPTED
		v.changed(kept, nil)
	}
	if n := len(v.acct.Orders) - keepEnded; n > 0 {
		v.acct.Orders = slices.DeleteFunc(v.acct.Orders, func(o *venueOrder) bool { n--; return n >= 0 && !open(o.Status) })
	}
	if lost {
		return venueOrder{}, errNoAnswer
	}
	return *kept, nil
}

// cancel ends an open order.
func (v *venue) cancel(clientID string) (venueOrder, error) {
	time.Sleep(v.latency)
	v.mu.Lock()
	defer v.mu.Unlock()
	o := v.byClientID(clientID)
	if o == nil || !open(o.Status) {
		return venueOrder{}, &refusal{1004, "no such open order"}
	}
	o.Status, o.AtNs = tdv1.OrderStatus_ORDER_STATUS_CANCELLED, time.Now().UnixNano()
	v.changed(o, nil)
	return *o, nil
}

// query finds an order, open or ended. nil without an error is one that the exchange never had.
func (v *venue) query(clientID string) (*venueOrder, error) {
	time.Sleep(v.latency)
	v.mu.Lock()
	defer v.mu.Unlock()
	if o := v.byClientID(clientID); o != nil {
		c := *o
		return &c, nil
	}
	return nil, nil
}

func (v *venue) byClientID(id string) *venueOrder {
	for _, o := range slices.Backward(v.acct.Orders) {
		if o.ClientID == id {
			return o
		}
	}
	return nil
}

// connect opens the private connection. The channel is closed when it is lost. Events of the time without one are
// gone: that is why a worker reads the snapshot after it.
func (v *venue) connect() (<-chan venueEvent, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.down() {
		return nil, errDown
	}
	if v.stream != nil {
		close(v.stream)
	}
	v.stream = make(chan venueEvent, 1024)
	return v.stream, nil
}

// snapshot is the whole account, as it is after event N.
func (v *venue) snapshot() (venueAccount, error) {
	time.Sleep(v.latency)
	v.mu.Lock()
	defer v.mu.Unlock()
	s := v.acct
	s.Orders, s.Prices, s.Positions = nil, nil, map[string]venuePosition{}
	for _, o := range v.acct.Orders {
		if open(o.Status) {
			c := *o
			s.Orders = append(s.Orders, &c)
		}
	}
	for ticker, p := range v.acct.Positions {
		s.Positions[ticker] = p
	}
	return s, nil
}
