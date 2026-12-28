package md

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	// Run stores the returned wait. A connection that came up yields 0, so the next failure
	// starts again at the base instead of continuing the old doubling.
	if d := Backoff(0, false, 0, 0); d != time.Second {
		t.Fatalf("first failure: %s", d)
	}
	if d := Backoff(time.Second, false, 0, 0); d != 2*time.Second {
		t.Fatalf("second failure: %s", d)
	}
	if d := Backoff(16*time.Second, false, 0, 0); d != 30*time.Second {
		t.Fatalf("cap: %s", d)
	}
	if d := Backoff(30*time.Second, false, 0, 0); d != 30*time.Second {
		t.Fatalf("stay at cap: %s", d)
	}
	if d := Backoff(5*time.Second, true, 0, 0); d != 0 {
		t.Fatalf("after a connection: %s", d)
	}
	if d := Backoff(5*time.Second, false, -1, 0); d != 0 {
		t.Fatalf("disabled: %s", d)
	}
	if d := Backoff(2*time.Second, false, 2*time.Second, 3*time.Second); d != 3*time.Second {
		t.Fatalf("custom cap: %s", d)
	}
}
