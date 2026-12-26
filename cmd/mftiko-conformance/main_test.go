package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/BullionBear/mftiko/contract/symbol"
)

// The TD suite places orders, so it does not start on a guess.
func TestTDNeedsAnOrder(t *testing.T) {
	good := []string{"-symbol", "Paper_Perp_BTCUSDT", "-tick", "0.1", "-qty", "1", "-price", "90"}
	for want, args := range map[string][]string{
		"-symbol":                      nil,
		"a price step":                 {"-symbol", "Paper_Perp_BTCUSDT", "-qty", "1", "-price", "90"},
		"a quantity":                   {"-symbol", "Paper_Perp_BTCUSDT", "-tick", "0.1", "-price", "90"},
		"a resting price":              {"-symbol", "Paper_Perp_BTCUSDT", "-tick", "0.1", "-qty", "1"},
		"not on the grid":              append(good, "-price", "90.05"),
		"-params is not a JSON object": append(good, "-params", "[]"),
		"-restore needs -disrupt":      append(good, "-restore", "true"),
		"no such file":                 append(good, "-credentials", "/nonexistent"),
	} {
		var out, errs bytes.Buffer
		if code := run(append(append([]string{"-plane", "td"}, args...), "--", "true"), &out, &errs); code != 2 || !strings.Contains(errs.String(), want) {
			t.Errorf("%v: exit %d, %q; want 2 and %q", args, code, errs.String(), want)
		}
	}
}

func TestTDConfig(t *testing.T) {
	creds := filepath.Join(t.TempDir(), "creds.json")
	if err := os.WriteFile(creds, []byte(`{"key_type":"hmac","key":"test-key-a","secret":"test-secret-a"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := tdConfig(options{
		symbol: "OKX_Perp_BTCUSDT", exchTicker: "BTC-USDT-SWAP", tick: 0.1, step: 0.01, size: 0.01, qty: 0.02, price: 90, cross: 110,
		kind: "OKX", simulated: true, creds: creds, params: `{"a":1}`, lose: `test "$CLIENT_ORDER_ID" = 7 && test "$WORKER_PID" = 5`,
	}, []string{"w"})
	if err != nil {
		t.Fatal(err)
	}
	s := cfg.Symbol
	if s.Ticker.String() != "OKX_Perp_BTCUSDT" || s.ExchTicker != "BTC-USDT-SWAP" || s.ContractSize != 0.01 ||
		s.Filters[symbol.PriceTick] != 0.1 || s.Filters[symbol.QtyStep] != 0.01 {
		t.Errorf("symbol: %+v", s)
	}
	if in := cfg.Init; in.GetKind() != "OKX" || !in.GetSimulated() || in.GetCredentials().GetSecret() != "test-secret-a" || string(in.GetParams()) != `{"a":1}` {
		t.Errorf("init: kind %q, simulated %v, params %s", in.GetKind(), in.GetSimulated(), in.GetParams())
	}
	if cfg.Disrupt != nil || cfg.Restore != nil {
		t.Error("a hook that was not given is there")
	}
	if err := cfg.Lose(t.Context(), 5, "7"); err != nil {
		t.Errorf("lose: %v", err)
	}
	if err := cfg.Lose(t.Context(), 5, "8"); err == nil {
		t.Error("a hook that fails is not noticed")
	}
}
