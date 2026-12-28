package conformance

import (
	"context"
	"flag"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/contract/symbol"
	"github.com/BullionBear/mftiko/exchange"
	"github.com/BullionBear/mftiko/exchange/exchangetest"
	"github.com/BullionBear/mftiko/internal/platform/conform"
)

func TestMain(m *testing.M) {
	if os.Getenv(envWorker) == "1" {
		os.Exit(runWorker())
	}
	flag.Parse()
	if err := flag.Set("test.parallel", "12"); err != nil { // a run waits far more than it computes
		panic(err)
	}
	os.Exit(m.Run())
}

const testKey, testSecret = "test-key-a", "test-secret-a"

func instrument() symbol.Info {
	return symbol.Info{
		UID: 1001, ExchTicker: "BTCUSDT", ContractSize: 1, Status: symbol.Tradable,
		Ticker:  symbol.UniversalTicker{Venue: "Fake", Category: symbol.Perp, Symbol: "BTCUSDT"},
		Filters: symbol.Filters{symbol.PriceTick: 0.1, symbol.QtyStep: 0.001, symbol.MinQty: 0.001},
	}
}

// against is a run of the built-in worker against a fake venue. The venue does not match, so this fills what crosses.
func against(t *testing.T, fault string, applied bool) Config {
	t.Helper()
	const cross = 101
	v := exchangetest.NewAccountVenue(exchangetest.AccountOptions{Key: testKey})
	key := symbol.ExchKey{Venue: "Fake", Category: symbol.Perp, ExchTicker: "BTCUSDT"}
	v.SetLeverage(key, 5)
	v.SetBalance(exchange.Balance{Asset: "USDT", Free: 1000})
	srv := httptest.NewServer(v.HTTP())
	t.Cleanup(srv.Close)
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go func() {
		for size := 0.0; ctx.Err() == nil; time.Sleep(5 * time.Millisecond) {
			for _, o := range v.OpenOrders() {
				if o.Price < cross {
					continue
				}
				for range 2 { // two fills of one order
					if _, err := v.Fill(o.ClientOrderID, o.Qty/2, 100); err != nil {
						t.Errorf("fill: %v", err)
					}
				}
				size += o.Qty
				v.SetPosition(exchange.Position{Exch: key, Size: size, EntryPrice: 100})
			}
		}
	}()
	return Config{
		Command: []string{os.Args[0]}, Env: []string{envWorker + "=1", envFault + "=" + fault},
		Symbol: instrument(), Qty: 0.002, Price: 90, Cross: cross, Wait: 10 * time.Second,
		Init: &tdctlv1.InitPayload{
			Kind: "Fake", RestUrl: srv.URL, StreamUrl: "ws" + strings.TrimPrefix(srv.URL, "http"),
			Credentials: &tdctlv1.Credentials{KeyType: "hmac", Key: testKey, Secret: testSecret},
		},
		Disrupt: func(context.Context, int, string) error { v.FailDials(1 << 30); v.Disconnect(); return nil },
		Restore: func(context.Context, int, string) error { v.FailDials(0); return nil },
		Lose: func(_ context.Context, _ int, cid string) error {
			v.OnSubmit(cid, exchangetest.Outcome{NoAnswer: true, Applied: applied})
			return nil
		},
	}
}

// The built-in worker keeps the contract, whether or not the venue had the order it did not answer.
func TestBuiltIn(t *testing.T) {
	for name, applied := range map[string]bool{"applied": true, "not applied": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rep, err := Run(context.Background(), against(t, "", applied))
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range rep.Checks {
				if c.Status != conform.Pass {
					t.Fatalf("\n%s", rep.Table())
				}
			}
		})
	}
}

// A worker that breaks a rule fails the check of that rule. It is the built-in one with one thing changed on its way
// out or in.
func TestFaults(t *testing.T) {
	for _, tc := range faults {
		t.Run(tc.fault, func(t *testing.T) {
			t.Parallel()
			// What becomes of an unanswered order is only asked when no private event says so.
			applied := !slices.Contains([]string{"no_conclusion", "not_placed", "resubmit_unknown"}, tc.fault)
			rep, err := Run(context.Background(), against(t, tc.fault, applied))
			if err != nil {
				t.Fatal(err)
			}
			if i := slices.IndexFunc(rep.Checks, func(c conform.Check) bool { return c.ID == tc.check }); i < 0 ||
				rep.Checks[i].Status != conform.Fail || !strings.Contains(rep.Checks[i].Detail, tc.detail) {
				t.Fatalf("want %s to fail with %q\n%s", tc.check, tc.detail, rep.Table())
			}
			// Nothing before it fails, but for what is watched all along.
			for _, c := range rep.Checks {
				if c.ID == tc.check {
					break
				}
				if c.Status == conform.Fail && c.ID != CheckEvents && !slices.Contains(tc.also, c.ID) {
					t.Fatalf("%s failed before %s\n%s", c.ID, tc.check, rep.Table())
				}
			}
		})
	}
}

// What the caller has to give.
func TestConfig(t *testing.T) {
	good := Config{Command: []string{"true"}, Symbol: instrument(), Qty: 1, Price: 1}
	for want, edit := range map[string]func(*Config){
		"no worker command":    func(c *Config) { c.Command = nil },
		"a symbol":             func(c *Config) { c.Symbol = symbol.Info{} },
		"a quantity":           func(c *Config) { c.Qty = 0 },
		"a resting price":      func(c *Config) { c.Price = -1 },
		"places real orders":   func(c *Config) { c.Price = 0 },
		"a price step":         func(c *Config) { c.Symbol.Filters = nil },
		"is not on the grid":   func(c *Config) { c.Price = 1.05 },
		"is below the resting": func(c *Config) { c.Cross = 0.5 },
	} {
		c := good
		edit(&c)
		if _, err := Run(context.Background(), c); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}
}
