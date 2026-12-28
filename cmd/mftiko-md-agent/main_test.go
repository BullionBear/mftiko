package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/BullionBear/mftiko/internal/platform/natsdev"
)

func TestRetainDays(t *testing.T) {
	if _, err := retainFor(0); err == nil || !strings.Contains(err.Error(), "log retain") {
		t.Fatal(err)
	}
	d, err := retainFor(7)
	if err != nil || d != 7*24*time.Hour {
		t.Fatalf("retainFor(7) = %s, %v", d, err)
	}
	if _, err := retainFor(1 << 30); err == nil || !strings.Contains(err.Error(), "log retain") {
		t.Fatal(err)
	}
	err = run(context.Background(), "", "", "", "", "", nil, "", "", "", "", 0, 0, sourceFlags{}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "log retain") {
		t.Fatal(err)
	}
}

// A key without the account, or a file that is not a seed, stops the agent; no key is an instance without sources.
func TestSourceCreds(t *testing.T) {
	if c, err := (sourceFlags{}).creds(); c != nil || err != nil {
		t.Fatal("no key", err)
	}
	dir := t.TempDir()
	if err := natsdev.Generate(dir, natsdev.Options{}); err != nil {
		t.Fatal(err)
	}
	lay, err := natsdev.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(dir, lay.Manifest.MDSources[0].SigningKeyFile)
	c, err := sourceFlags{account: lay.Manifest.Account, key: key}.creds()
	if err != nil {
		t.Fatal(err)
	}
	got, err := c("00000000000000aa")
	if err != nil || got.GetInboxPrefix() != "_INBOX_md_00000000000000aa" || got.GetUserJwt() == "" || got.GetSeed() == "" {
		t.Fatalf("%v", err)
	}
	for _, f := range []sourceFlags{{key: key}, {account: lay.Manifest.Account, key: filepath.Join(dir, "manifest.json")}} {
		if _, err := f.creds(); err == nil {
			t.Fatalf("%+v was accepted", f)
		}
	}
}
