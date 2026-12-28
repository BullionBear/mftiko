package main

import (
	"errors"
	"math"
	"path/filepath"
	"testing"

	tdv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/td/v1"
)

const ticker = "Paper_Perp_X"

func newVenue(t *testing.T, state string) *venue {
	t.Helper()
	v, err := openVenue(params{State: state, Prices: map[string]float64{ticker: 100}, Asset: "USDT", Cash: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The position and the cash after each fill, through adding, reducing, turning round and closing.
func TestPositions(t *testing.T) {
	v := newVenue(t, filepath.Join(t.TempDir(), "a.json"))
	for i, step := range []struct {
		price             float64
		sell              bool
		qty               float64
		size, entry, cash float64
	}{
		{100, false, 2, 2, 100, 1000},
		{110, false, 2, 4, 105, 1000},
		{115, true, 1, 3, 105, 1010},
		{95, true, 5, -2, 95, 980}, // 3 closed at a loss of 10 each, and 2 short
		{85, true, 2, -4, 90, 980},
		{80, false, 1, -3, 90, 990},
		{100, false, 3, 0, 90, 960},
		{50, false, 1, 1, 50, 960},
	} {
		v.mu.Lock()
		v.acct.Prices[ticker] = step.price
		v.mu.Unlock()
		o, err := v.place(venueOrder{ClientID: string(rune('a' + i)), Ticker: ticker, Market: true, Sell: step.sell, Qty: step.qty})
		if err != nil || o.Status != tdv1.OrderStatus_ORDER_STATUS_FILLED || o.AvgPrice != step.price {
			t.Fatalf("step %d: %+v, %v", i, o, err)
		}
		s, _ := v.snapshot()
		p := s.Positions[ticker]
		if math.Abs(p.Size-step.size) > 1e-9 || math.Abs(p.Entry-step.entry) > 1e-9 || math.Abs(s.Cash-step.cash) > 1e-9 {
			t.Fatalf("step %d: size %v, entry %v, cash %v; want %v, %v, %v", i, p.Size, p.Entry, s.Cash, step.size, step.entry, step.cash)
		}
	}
}

// What the exchange refuses, and that the account is there after the process has gone.
func TestVenueOutlivesTheWorker(t *testing.T) {
	state := filepath.Join(t.TempDir(), "a.json")
	v := newVenue(t, state)
	if _, err := v.place(venueOrder{ClientID: "rests", Ticker: ticker, Qty: 1, Price: 90}); err != nil {
		t.Fatal(err)
	}
	for _, o := range []venueOrder{
		{ClientID: "rests", Ticker: ticker, Qty: 1, Price: 90},
		{ClientID: "b", Ticker: ticker, Qty: 1, Price: 100, PostOnly: true},
		{ClientID: "c", Ticker: ticker, Qty: 1, Price: 100, ReduceOnly: true},
	} {
		if _, err := v.place(o); !errors.As(err, new(*refusal)) {
			t.Errorf("%+v was not refused: %v", o, err)
		}
	}
	if o, err := v.place(venueOrder{ClientID: "d", Ticker: ticker, Qty: 1, Price: 90, Immediate: true}); err != nil || o.Status != tdv1.OrderStatus_ORDER_STATUS_EXPIRED {
		t.Errorf("an IOC order that does not reach the price: %+v, %v", o, err)
	}
	next := newVenue(t, state)
	s, _ := next.snapshot()
	if len(s.Orders) != 1 || s.Orders[0].ClientID != "rests" {
		t.Fatalf("after a restart: %+v", s.Orders)
	}
	if o, err := next.query("d"); err != nil || o == nil {
		t.Fatalf("an order that ended cannot be asked about: %v, %v", o, err)
	}
	if o, err := next.query("never"); err != nil || o != nil {
		t.Fatalf("an order nobody sent: %v, %v", o, err)
	}
}
