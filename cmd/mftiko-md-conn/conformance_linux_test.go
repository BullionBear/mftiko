package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/internal/md/conformance"
)

const envWorker = "MFTIKO_TEST_MD_CONN"

func TestMain(m *testing.M) {
	if os.Getenv(envWorker) == "1" {
		os.Exit(run())
	}
	os.Exit(m.Run())
}

// venue is enough of Binance spot for the built-in worker: combined subscriptions on one websocket, the diff depth
// stream, and the REST snapshot it is synced with.
type venue struct {
	mu         sync.Mutex
	conns      map[*websocket.Conn]context.CancelFunc
	bids, asks map[int]float64 // price in ticks of 0.01
	last       int64
	trade      int64
}

func newVenue() *venue {
	v := &venue{conns: map[*websocket.Conn]context.CancelFunc{}, bids: map[int]float64{}, asks: map[int]float64{}, last: 100}
	for i := 1; i <= 20; i++ {
		v.bids[10000-i], v.asks[10000+i] = float64(i), float64(i)
	}
	return v
}

func (v *venue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasSuffix(r.URL.Path, "/depth") {
		v.mu.Lock()
		defer v.mu.Unlock()
		side := func(m map[int]float64) [][2]string {
			out := [][2]string{}
			for p, q := range m {
				out = append(out, [2]string{price(p), qty(q)})
			}
			return out
		}
		json.NewEncoder(w).Encode(map[string]any{"lastUpdateId": v.last, "bids": side(v.bids), "asks": side(v.asks)}) //nolint:errcheck // the worker went
		return
	}
	c, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	v.mu.Lock()
	v.conns[c] = cancel
	v.mu.Unlock()
	defer func() {
		cancel()
		v.mu.Lock()
		delete(v.conns, c)
		v.mu.Unlock()
		c.CloseNow()
	}()
	var mu sync.Mutex
	streams := map[string]bool{}
	write := func(m any) bool {
		b, err := json.Marshal(m)
		return err == nil && c.Write(ctx, websocket.MessageText, b) == nil
	}
	go func() {
		defer cancel()
		for {
			_, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			var q struct {
				Method string   `json:"method"`
				Params []string `json:"params"`
				ID     int64    `json:"id"`
			}
			if json.Unmarshal(b, &q) != nil {
				return
			}
			mu.Lock()
			for _, s := range q.Params {
				if q.Method == "SUBSCRIBE" {
					streams[s] = true
				} else {
					delete(streams, s)
				}
			}
			ok := write(map[string]any{"result": nil, "id": q.ID})
			mu.Unlock()
			if !ok {
				return
			}
		}
	}()
	for t := time.NewTicker(20 * time.Millisecond); ; {
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		mu.Lock()
		for s := range streams {
			if ev := v.event(s); ev != nil && !write(ev) {
				mu.Unlock()
				return
			}
		}
		mu.Unlock()
	}
}

func price(p int) string   { return fmt.Sprintf("%.2f", float64(p)/100) }
func qty(q float64) string { return fmt.Sprintf("%.5f", q) }

// event is the next message of one stream. One connection asks for the depth, so each update is sent once.
func (v *venue) event(stream string) map[string]any {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := time.Now().UnixMilli()
	symbol, kind, _ := strings.Cut(stream, "@")
	symbol = strings.ToUpper(symbol)
	switch {
	case kind == "trade":
		v.trade++
		return map[string]any{"e": "trade", "E": now, "s": symbol, "t": v.trade, "p": price(10000 + rand.IntN(9) - 4), "q": "0.50000", "T": now, "m": false, "M": true}
	case strings.HasPrefix(kind, "depth"):
		first := v.last + 1
		bids, asks := [][2]string{}, [][2]string{}
		for range 2 {
			v.last++
			if p, q := rand.IntN(30)+1, float64(rand.IntN(5)); len(bids) == 0 { // one price once in an update, as the venue does
				bids = append(bids, change(v.bids, 10000-p, q))
			} else {
				asks = append(asks, change(v.asks, 10000+p, q))
			}
		}
		return map[string]any{"e": "depthUpdate", "E": now, "s": symbol, "U": first, "u": v.last, "b": bids, "a": asks}
	case strings.HasPrefix(kind, "kline_"):
		return map[string]any{"e": "kline", "E": now, "s": symbol, "k": map[string]any{
			"t": now / 60000 * 60000, "T": now/60000*60000 + 59999, "s": symbol, "i": strings.TrimPrefix(kind, "kline_"),
			"f": 1, "L": 2, "o": "100.00", "c": "100.01", "h": "100.02", "l": "99.99", "v": "10.0", "n": 2, "x": false, "q": "1000.0", "V": "5.0", "Q": "500.0", "B": "0"}}
	}
	return nil
}

func change(side map[int]float64, p int, q float64) [2]string {
	if q == 0 && len(side) > 5 {
		delete(side, p)
	} else {
		q = max(q, 1)
		side[p] = q
	}
	return [2]string{price(p), qty(q)}
}

// drop closes every websocket, as the venue does after 24 hours.
func (v *venue) drop() {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, cancel := range v.conns {
		cancel()
	}
}

// The built-in worker keeps the same contract as a declared one (E24-D007).
func TestConformance(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for tens of seconds")
	}
	v := newVenue()
	srv := httptest.NewServer(v)
	defer srv.Close()
	rep, err := conformance.Run(context.Background(), conformance.Config{
		Command: []string{os.Args[0]},
		Env:     []string{envWorker + "=1", `MFTIKO_MD_REST_ENDPOINTS={"Binance":"` + srv.URL + `"}`},
		Feeds:   []string{"trade.Binance_Spot_BTCUSDT", "orderbook_delta.Binance_Spot_BTCUSDT", "kline_1m.Binance_Spot_BTCUSDT"},
		BuiltIn: &mdctlv1.InitPayload{Venue: "Binance", Route: exchange.RouteDefault, Url: "ws" + strings.TrimPrefix(srv.URL, "http") + "/stream"},
		Disrupt: func(context.Context, int) error { v.drop(); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + rep.Table())
	if rep.Failed() {
		t.Fail()
	}
}
