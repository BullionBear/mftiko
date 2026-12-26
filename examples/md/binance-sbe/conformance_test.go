//go:build unix

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// TestConformance is the platform's black-box suite (PROTOCOL §13.9) on the built program, against the stand-in venue.
// Every check has to pass, the reconnect too: the suite's -disrupt signals this process, which drops the connections.
func TestConformance(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "binance-sbe")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	v := newVenue(t, "BTCUSDT")
	defer v.run("BTCUSDT")()
	drop := make(chan os.Signal, 1)
	signal.Notify(drop, syscall.SIGUSR1)
	defer signal.Stop(drop)
	go func() {
		for range drop {
			v.drop(func(int, *vconn) bool { return true })
		}
	}()
	creds := filepath.Join(dir, "credentials.json")
	if err := os.WriteFile(creds, fmt.Appendf(nil, `{"key_type":"ed25519","key":%q,"secret":"a-private-key-that-is-not-needed"}`, testKey), 0o600); err != nil {
		t.Fatal(err)
	}
	p := v.params()
	args, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("go", "tool", "mftiko-conformance", "-plane", "md",
		"-feeds", strings.Join([]string{btcTrade, btcQuote, btcBook}, ","), "-params", string(args), "-credentials", creds,
		"-disrupt", fmt.Sprintf("kill -USR1 %d", os.Getpid()), "--", bin)
	var table strings.Builder
	cmd.Stderr = &table
	raw, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v\n%s", err, table.String())
	}
	var rep struct {
		Checks []struct{ Name, Status string }
	}
	if err := json.Unmarshal(raw, &rep); err != nil || len(rep.Checks) == 0 {
		t.Fatalf("%v: %s", err, raw)
	}
	for _, c := range rep.Checks {
		if c.Status != "pass" {
			t.Fatalf("%s is %s\n%s", c.Name, c.Status, table.String())
		}
	}
	t.Logf("%d checks", len(rep.Checks))
}
