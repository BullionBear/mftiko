package migrations

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/pgtest"
)

// TestControlPlaneDown is migration 0015 taken back and applied again. What it does is tested in internal/platform/kv.
func TestControlPlaneDown(t *testing.T) {
	srv := pgtest.Start(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := Up(ctx, srv.DSN()); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, srv.DSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	schemas := func() (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_namespace WHERE nspname = 'cp'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if schemas() != 1 {
		t.Fatal("no cp schema")
	}
	apply(t, ctx, conn, "0015_control_plane.down.sql")
	if schemas() != 0 {
		t.Fatal("cp is left")
	}
	apply(t, ctx, conn, "0015_control_plane.up.sql")
	if schemas() != 1 {
		t.Fatal("cp did not come back")
	}
}
