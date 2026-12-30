package kvtest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/BullionBear/mftiko/internal/platform/kv"
)

// The store keeps only the latest state of a key, and says of who is connected nothing at all. A test that asserts on
// what happened in between, or on a process that waits its turn, asks here.

// Named is dsn for a process that goes by app at Postgres (Connected).
func Named(dsn, app string) string { return dsn + "&application_name=" + app }

// Connected reports whether a process that goes by app is connected.
func (s *Server) Connected(t testing.TB, app string) (yes bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	err := s.Conn(t).QueryRow(ctx,
		`SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname = current_database() AND application_name = $1)`, app).Scan(&yes)
	if err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	return yes
}

// History is every state each key had, kept by a trigger from Record on.
type History struct{ pool *pgxpool.Pool }

// Record starts a History of the store. Call it once per store.
func (s *Server) Record(t testing.TB) *History {
	t.Helper()
	for _, sql := range []string{
		`CREATE TABLE public.kvtest_history (n bigserial PRIMARY KEY, key text COLLATE "C", value bytea, create_rev bigint, mod_rev bigint, version bigint, deleted boolean)`,
		`CREATE FUNCTION public.kvtest_record() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER AS $$
BEGIN
	INSERT INTO public.kvtest_history (key, value, create_rev, mod_rev, version, deleted)
	VALUES (NEW.key, NEW.value, NEW.create_rev, NEW.mod_rev, NEW.version, NEW.deleted_at IS NOT NULL);
	RETURN NULL;
END $$`,
		`CREATE TRIGGER kvtest_record AFTER INSERT OR UPDATE ON cp.kv FOR EACH ROW EXECUTE FUNCTION public.kvtest_record()`,
	} {
		s.Exec(t, sql)
	}
	pool, err := pgxpool.New(context.Background(), s.dsn)
	if err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	t.Cleanup(pool.Close)
	return &History{pool}
}

// Since is what happened to the keys that start with prefix after revision rev, in order.
func (h *History) Since(ctx context.Context, prefix string, rev int64) ([]kv.Event, error) {
	rows, err := h.pool.Query(ctx, `SELECT key, value, create_rev, mod_rev, version, deleted FROM public.kvtest_history
WHERE starts_with(key, $1) AND mod_rev > $2 ORDER BY mod_rev, n`, prefix, rev)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (e kv.Event, err error) {
		err = r.Scan(&e.Key, &e.Value, &e.CreateRevision, &e.ModRevision, &e.Version, &e.Deleted)
		return e, err
	})
}
