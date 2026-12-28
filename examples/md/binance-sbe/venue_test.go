package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"example.com/binance-sbe/sbe"
)

const testKey = "test-ed25519-api-key"

// venue is a stand-in for stream-sbe.binance.com and for /api/v3/depth. It makes up one market a symbol, sends it to
// every connection with a delay of the connection's own, and remembers what was true at each update id.
type venue struct {
	t   testing.TB
	srv *httptest.Server

	mu       sync.Mutex
	markets  map[string]*market
	conns    []*vconn // in the order they came
	dials    int
	loseDiff int // depth updates to keep from one connection
	restBusy int // depth requests to answer 429
	restOld  int // depth requests to answer with an old book
}

const (
	px8  = 1_000_000 // one tick of 0.01, at exponent -8
	qty5 = 1000      // 0.01, at exponent -5
)

type market struct {
	symbol     string
	tradeID    int64
	updateID   int64
	bids, asks map[int64]int64 // tick to quantity
	history    []state
	at         map[int64]state // by exchange time, ns
	quotes     []int64         // exchange time of every quote, ns
}

type state struct {
	last       int64
	bids, asks map[int64]int64
}

type vconn struct {
	ws   *websocket.Conn
	ctx  context.Context
	stop context.CancelFunc
	lag  time.Duration
	out  chan packet
	subs map[string]bool
}

type packet struct {
	at   time.Time
	typ  websocket.MessageType
	data []byte
}

func newVenue(t testing.TB, symbols ...string) *venue {
	v := &venue{t: t, markets: map[string]*market{}}
	for i, s := range symbols {
		m := &market{symbol: s, tradeID: int64(1000 * (i + 1)), updateID: int64(50000 * (i + 1)), bids: map[int64]int64{}, asks: map[int64]int64{}, at: map[int64]state{}}
		for k := int64(1); k <= 30; k++ {
			m.bids[10000-k], m.asks[10000+k] = k, k
		}
		v.markets[s] = m
		m.remember(0)
	}
	v.srv = httptest.NewServer(http.HandlerFunc(v.serve))
	t.Cleanup(func() { v.drop(func(int, *vconn) bool { return true }); v.srv.Close() })
	return v
}

func (v *venue) params() params {
	p := defaults()
	p.WSURL, p.RESTURL = "ws"+strings.TrimPrefix(v.srv.URL, "http")+"/ws", v.srv.URL
	return p
}

func (m *market) remember(tsNs int64) {
	cp := func(in map[int64]int64) map[int64]int64 {
		out := make(map[int64]int64, len(in))
		for k, q := range in {
			out[k] = q
		}
		return out
	}
	s := state{m.updateID, cp(m.bids), cp(m.asks)}
	m.history = append(m.history, s)
	if tsNs != 0 {
		m.at[tsNs] = s
	}
}

// run moves the markets of symbols every millisecond or so until the returned function is called.
func (v *venue) run(symbols ...string) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for sleep(ctx, time.Millisecond) {
			for _, s := range symbols {
				v.step(s)
			}
		}
	}()
	return func() { cancel(); <-done }
}

// step is one moment of a market: some trades, one depth update of a few ids, and the quote after it.
func (v *venue) step(symbol string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	m := v.markets[symbol]
	us := time.Now().UnixMicro()
	if rand.IntN(3) == 0 {
		var ts []sbe.Trade
		for range 1 + rand.IntN(3) {
			m.tradeID++
			ts = append(ts, sbe.Trade{ID: m.tradeID, Price: float64(9990 + rand.IntN(20)), Qty: float64(1 + rand.IntN(9)), BuyerMaker: rand.IntN(2) == 0})
		}
		v.send(strings.ToLower(symbol)+"@trade", encodeTrades(us, symbol, ts))
	}
	first := m.updateID + 1
	m.updateID += 1 + rand.Int64N(4)
	bids, asks := m.change(m.bids, -1), m.change(m.asks, 1)
	m.remember(us * 1000)
	v.send(strings.ToLower(symbol)+"@depth", encodeDiff(us, symbol, first, m.updateID, bids, asks))
	m.quotes = append(m.quotes, us*1000)
	v.send(strings.ToLower(symbol)+"@bestBidAsk", encodeQuote(us, symbol, m.updateID, best(m.bids, -1), best(m.asks, 1), m))
}

// change sets a few levels to a new quantity, or deletes them. The best five stay.
func (m *market) change(side map[int64]int64, dir int64) [][2]int64 {
	var out [][2]int64
	for range 1 + rand.IntN(4) {
		tick, q := 10000+dir*(1+rand.Int64N(30)), rand.Int64N(50)
		if q == 0 && (tick-10000)*dir <= 5 {
			q = 1
		}
		out = append(out, [2]int64{tick, q})
		if q == 0 {
			delete(side, tick)
		} else {
			side[tick] = q
		}
	}
	return out
}

func best(side map[int64]int64, dir int64) int64 {
	for t := 10000 + dir; ; t += dir {
		if side[t] > 0 {
			return t
		}
	}
}

// send queues a frame for every connection that has the stream. The caller holds v.mu.
func (v *venue) send(stream string, frame []byte) {
	diff := strings.HasSuffix(stream, "@depth")
	for _, c := range v.conns {
		if !c.subs[stream] {
			continue
		}
		if diff && v.loseDiff > 0 {
			v.loseDiff--
			continue
		}
		c.push(websocket.MessageBinary, frame)
	}
}

func (c *vconn) push(typ websocket.MessageType, data []byte) {
	select {
	case c.out <- packet{time.Now().Add(c.lag), typ, data}:
	default:
		c.stop() // a client that does not keep up is cut off, as a venue does
	}
}

// drop ends the connections that pick chooses, as a lost network does: without a close frame.
func (v *venue) drop(pick func(i int, c *vconn) bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for i, c := range v.conns {
		if pick(i, c) {
			c.stop()
		}
	}
}

// shutdown announces the end of every connection, and does it after d.
func (v *venue) shutdown(d time.Duration) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, c := range v.conns {
		now := time.Now()
		c.push(websocket.MessageText, fmt.Appendf(nil, `{"e":"serverShutdown","E":%d,"T":%d}`, now.UnixMilli(), now.Add(d).UnixMilli()))
		time.AfterFunc(d, c.stop)
	}
}

func (v *venue) live() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.conns)
}

func (v *venue) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/api/v3/depth" {
		v.depth(w, r)
		return
	}
	if r.Header.Get("X-MBX-APIKEY") != testKey {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprintf(w, `{"code":-2015,"msg":"Invalid API-key %s"}`, r.Header.Get("X-MBX-APIKEY"))
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ctx, stop := context.WithCancel(context.Background())
	c := &vconn{ws: ws, ctx: ctx, stop: stop, lag: time.Duration(rand.IntN(25)) * time.Millisecond, out: make(chan packet, 1<<16), subs: map[string]bool{}}
	defer ws.CloseNow() //nolint:errcheck // the test's server
	v.mu.Lock()
	v.conns = append(v.conns, c)
	v.dials++
	v.mu.Unlock()
	defer func() {
		stop()
		v.mu.Lock()
		for i := range v.conns {
			if v.conns[i] == c {
				v.conns = append(v.conns[:i:i], v.conns[i+1:]...)
				break
			}
		}
		v.mu.Unlock()
	}()
	go func() {
		defer stop()
		for {
			select {
			case <-ctx.Done():
				return
			case p := <-c.out:
				if !sleep(ctx, time.Until(p.at)) || ws.Write(ctx, p.typ, p.data) != nil {
					return
				}
			}
		}
	}()
	for {
		_, raw, err := ws.Read(ctx)
		if err != nil {
			return
		}
		var req struct {
			Method string
			Params []string
			ID     int
		}
		if json.Unmarshal(raw, &req) != nil {
			return
		}
		v.mu.Lock()
		for _, s := range req.Params {
			if s != strings.ToLower(s) && !strings.HasSuffix(s, "@bestBidAsk") {
				v.t.Errorf("stream name %q", s)
			}
			if req.Method == "SUBSCRIBE" {
				c.subs[s] = true
			} else {
				delete(c.subs, s)
			}
		}
		c.push(websocket.MessageText, fmt.Appendf(nil, `{"result":null,"id":%d}`, req.ID))
		v.mu.Unlock()
	}
}

func (v *venue) depth(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-MBX-APIKEY") != "" {
		v.t.Error("the API key was sent with a request that needs none")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.restBusy > 0 {
		v.restBusy--
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	m := v.markets[r.URL.Query().Get("symbol")]
	if m == nil {
		http.Error(w, `{"code":-1121,"msg":"Invalid symbol."}`, http.StatusBadRequest)
		return
	}
	s := m.history[len(m.history)-1]
	if v.restOld > 0 {
		v.restOld--
		s = m.history[max(0, len(m.history)-200)]
	}
	side := func(in map[int64]int64) [][2]string {
		out := [][2]string{}
		for t, q := range in {
			out = append(out, [2]string{strconv.FormatFloat(float64(t)/100, 'f', 8, 64), strconv.FormatFloat(float64(q)/100, 'f', 8, 64)})
		}
		return out
	}
	json.NewEncoder(w).Encode(map[string]any{"lastUpdateId": s.last, "bids": side(s.bids), "asks": side(s.asks)}) //nolint:errcheck // the test's server
}

// ---------- the encoders ----------

var le = binary.LittleEndian

func header(block, template uint16) []byte {
	b := le.AppendUint16(nil, block)
	b = le.AppendUint16(b, template)
	b = le.AppendUint16(b, 1)
	return le.AppendUint16(b, 0)
}

func symbolOf(b []byte, s string) []byte { return append(append(b, byte(len(s))), s...) }

// expPQ are the exponents of price and quantity.
func expPQ(b []byte) []byte { return append(b, 0xf8, 0xfb) } // -8, -5

func encodeTrades(us int64, symbol string, ts []sbe.Trade) []byte {
	b := header(18, 10000)
	b = le.AppendUint64(b, uint64(us+3))
	b = expPQ(le.AppendUint64(b, uint64(us)))
	b = le.AppendUint32(le.AppendUint16(b, 25), uint32(len(ts)))
	for _, t := range ts {
		b = le.AppendUint64(b, uint64(t.ID))
		b = le.AppendUint64(b, uint64(t.Price)*px8)
		b = le.AppendUint64(b, uint64(t.Qty)*qty5)
		if t.BuyerMaker {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	}
	return symbolOf(b, symbol)
}

func encodeQuote(us int64, symbol string, id, bid, ask int64, m *market) []byte {
	b := header(50, 10001)
	b = le.AppendUint64(b, uint64(us))
	b = expPQ(le.AppendUint64(b, uint64(id)))
	for _, x := range []int64{bid * px8, m.bids[bid] * qty5, ask * px8, m.asks[ask] * qty5} {
		b = le.AppendUint64(b, uint64(x))
	}
	return symbolOf(b, symbol)
}

func encodeDiff(us int64, symbol string, first, last int64, bids, asks [][2]int64) []byte {
	b := header(26, 10003)
	b = le.AppendUint64(b, uint64(us))
	b = le.AppendUint64(b, uint64(first))
	b = expPQ(le.AppendUint64(b, uint64(last)))
	for _, side := range [][][2]int64{bids, asks} {
		b = le.AppendUint16(le.AppendUint16(b, 16), uint16(len(side)))
		for _, l := range side {
			b = le.AppendUint64(b, uint64(l[0]*px8))
			b = le.AppendUint64(b, uint64(l[1]*qty5))
		}
	}
	return symbolOf(b, symbol)
}
