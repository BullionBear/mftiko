package main

import (
	"context"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	mdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/mdctl/v1"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/exchange/exchangetest"
	"github.com/BullionBear/mftiko/internal/md/conformance"
)

const envWorker = "MFTIKO_TEST_MD_CONN"

func TestMain(m *testing.M) {
	if os.Getenv(envWorker) == "1" {
		os.Exit(run())
	}
	os.Exit(m.Run())
}

// The built-in worker keeps the same contract as a declared one (E24-D007).
func TestConformance(t *testing.T) {
	if testing.Short() {
		t.Skip("runs for tens of seconds")
	}
	v := exchangetest.NewBinanceSpot()
	srv := httptest.NewServer(v)
	defer srv.Close()
	rep, err := conformance.Run(context.Background(), conformance.Config{
		Command: []string{os.Args[0]},
		Env:     []string{envWorker + "=1", `MFTIKO_MD_REST_ENDPOINTS={"Binance":"` + srv.URL + `"}`},
		Feeds:   []string{"trade.Binance_Spot_BTCUSDT", "orderbook_delta.Binance_Spot_BTCUSDT", "kline_1m.Binance_Spot_BTCUSDT"},
		BuiltIn: &mdctlv1.InitPayload{Venue: "Binance", Route: exchange.RouteDefault, Url: "ws" + strings.TrimPrefix(srv.URL, "http") + "/stream"},
		Disrupt: func(context.Context, int) error { v.Drop(); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Log("\n" + rep.Table())
	if rep.Failed() {
		t.Fail()
	}
}
