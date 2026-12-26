package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestRetainDays(t *testing.T) {
	if _, err := retainFor(0); err == nil || !strings.Contains(err.Error(), "log retain") {
		t.Fatal(err)
	}
	d, err := retainFor(7)
	if err != nil || d != 7*24*time.Hour {
		t.Fatalf("retainFor(7) = %s, %v", d, err)
	}
	err = run(context.Background(), options{}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "log retain") {
		t.Fatal(err)
	}
}

// Declared workers are off unless somebody says so, and a typo does not decide it either way (E24-D026).
func TestDeclaredWorkersFlag(t *testing.T) {
	for in, want := range map[string]string{"": "off", "false": "off", "0": "off", "true": "on", "1": "on", "yes": "error", "ture": "error"} {
		o := options{declared: in}
		o.artifact.DataDir = t.TempDir()
		w, err := o.workers(zerolog.Nop())
		got := "off"
		switch {
		case err != nil:
			got = "error"
		case w != nil:
			got = "on"
		}
		if got != want {
			t.Errorf("%q is %s, want %s", in, got, want)
		}
	}
	if _, err := (options{declared: "true"}).workers(zerolog.Nop()); err == nil {
		t.Error("no -data was accepted")
	}
}
