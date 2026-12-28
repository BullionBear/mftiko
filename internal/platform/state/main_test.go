package state

import (
	"os"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/state/etcdtest"
)

// shared is the etcd the tests of this package take in turn: onShared and proxied. A test that restarts or
// rebuilds etcd, or runs at a non-default token or session TTL, starts its own.
var shared etcdtest.Shared

func TestMain(m *testing.M) {
	code := m.Run()
	shared.Close()
	os.Exit(code)
}
