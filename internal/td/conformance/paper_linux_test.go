package conformance

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	tdctlv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/tdctl/v1"
	"github.com/BullionBear/mftiko/internal/platform/conform"
)

// The example is written with contract, and nothing else of mftiko.
func TestPaperExample(t *testing.T) {
	root, err := filepath.Abs("../../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin, state := filepath.Join(dir, "paper"), filepath.Join(dir, "account.json")
	cmd := exec.Command("go", "build", "-o", bin, "./examples/td/paper")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	params, err := json.Marshal(map[string]any{"state": state, "prices": map[string]float64{"Fake_Perp_BTCUSDT": 100}})
	if err != nil {
		t.Fatal(err)
	}
	rep, err := Run(context.Background(), Config{
		Command: []string{bin}, Symbol: instrument(), Qty: 0.002, Price: 90, Cross: 101, Wait: 20 * time.Second,
		Init:    &tdctlv1.InitPayload{Kind: "paper", Params: params, Credentials: &tdctlv1.Credentials{Key: testKey, Secret: testSecret}},
		Disrupt: func(context.Context, int, string) error { return os.WriteFile(state+".down", nil, 0o600) },
		Restore: func(context.Context, int, string) error { return os.Remove(state + ".down") },
		Lose: func(_ context.Context, _ int, cid string) error {
			return os.WriteFile(state+".lose", []byte(cid), 0o600)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rep.Checks {
		if c.Status != conform.Pass {
			t.Fatalf("\n%s", rep.Table())
		}
	}
}
