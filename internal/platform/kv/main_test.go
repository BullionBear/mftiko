package kv_test

import (
	"os"
	"testing"

	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

var shared kvtest.Shared

func TestMain(m *testing.M) {
	code := m.Run()
	shared.Close()
	os.Exit(code)
}
