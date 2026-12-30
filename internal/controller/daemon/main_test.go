package daemon

import (
	"os"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

// shared is the one Postgres of these tests, each of which takes a store of its own on it.
var shared kvtest.Shared

func TestMain(m *testing.M) {
	code := m.Run()
	shared.Close()
	os.Exit(code)
}
