package state

import (
	"os"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

// shared is the Postgres the tests of this package take databases of (onShared). A test that restarts it starts its own.
var shared kvtest.Shared

func TestMain(m *testing.M) {
	code := m.Run()
	shared.Close()
	os.Exit(code)
}
