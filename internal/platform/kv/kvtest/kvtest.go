// Package kvtest gives tests a control plane store of their own: a throwaway PostgreSQL (package pgtest) with every
// migration applied. It is imported by tests only. A Proxy in front of it can cut its clients off while Postgres keeps
// running. A Shared server is one Postgres that the tests of a binary take in turn, each with a database of its own.
//
// The owner, mftiko, needs no password. Tests make the other roles themselves (kv.ApplyRoles, or Apply), with Password.
package kvtest

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/pgtest"
	"github.com/BullionBear/mftiko/migrations"
)

const setupTimeout = 30 * time.Second

// secret is random per test binary: every password derives from it, so none is written down anywhere.
var secret = sync.OnceValue(func() []byte {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
})

// Password is the test password of role, the same for every server of this test binary.
func Password(role string) string {
	m := hmac.New(sha256.New, secret())
	m.Write([]byte(role))
	return hex.EncodeToString(m.Sum(nil))
}

// Server is one store.
type Server struct {
	pg  *pgtest.Server
	dsn string
}

// Start gives the test a Postgres of its own, which it may stop and restart. It is killed when the test ends. Without a
// postgres binary the test is skipped, as pgtest says.
func Start(t testing.TB) *Server {
	t.Helper()
	pg := pgtest.Start(t)
	s := &Server{pg: pg, dsn: pg.DSN()}
	if err := migrate(s.dsn); err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	return s
}

func migrate(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	_, err := migrations.Up(ctx, dsn)
	return err
}

// DSN is the owner's.
func (s *Server) DSN() string { return s.dsn }

// DSNAs is role's.
func (s *Server) DSNAs(role string) string { return s.DSNWith(role, Password(role)) }

// DSNWith is role's with another secret than Password's.
func (s *Server) DSNWith(role, secret string) string {
	u, err := url.Parse(s.dsn)
	if err != nil {
		panic(err) // built by pgtest
	}
	u.User = url.UserPassword(role, secret)
	return u.String()
}

// Client is the owner's connection to the store. It is closed when the test ends.
func (s *Server) Client(t testing.TB) *kv.Client {
	t.Helper()
	return open(t, s.dsn)
}

// ClientAs is role's.
func (s *Server) ClientAs(t testing.TB, role string) *kv.Client {
	t.Helper()
	return open(t, s.DSNAs(role))
}

func open(t testing.TB, dsn string) *kv.Client {
	t.Helper()
	c, err := kv.Open(dsn, kv.Options{})
	if err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

// Conn is the owner's plain connection, for what the store's client has no call for. It is closed when the test ends.
func (s *Server) Conn(t testing.TB) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

// Exec runs sql as the owner.
func (s *Server) Exec(t testing.TB, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, s.dsn)
	if err == nil {
		defer conn.Close(ctx)
		_, err = conn.Exec(ctx, sql, args...)
	}
	if err != nil {
		t.Fatalf("kvtest: %s: %v", sql, err)
	}
}

// Apply makes the store's roles and permissions those of roles, with Password.
func (s *Server) Apply(t testing.TB, roles []kv.Role) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, s.dsn)
	if err == nil {
		defer conn.Close(ctx)
		_, err = kv.ApplyRoles(ctx, conn, roles, func(name string) (string, error) { return Password(name), nil })
	}
	if err != nil {
		t.Fatalf("kvtest: %v", err)
	}
}

// TakeOver is another process winning inst's lease, unknown to the one that holds it.
func (s *Server) TakeOver(t testing.TB, inst string) {
	t.Helper()
	s.Exec(t, `UPDATE cp.lease SET epoch = epoch + 1, holder = 'another', expires_at = clock_timestamp() + interval '1 minute' WHERE inst = $1`, inst)
}

// RunOut is inst's lease running out, unknown to the process that holds it. The next reader clears it.
func (s *Server) RunOut(t testing.TB, inst string) {
	t.Helper()
	s.Exec(t, `UPDATE cp.lease SET expires_at = clock_timestamp() - interval '1 second' WHERE inst = $1`, inst)
}

// Stop kills Postgres. Only a server from Start: others use a shared one.
func (s *Server) Stop(t testing.TB) {
	t.Helper()
	s.own(t)
	s.pg.Stop()
}

// Restart starts Postgres again, on the same data and port; it kills it first if it runs.
func (s *Server) Restart(t testing.TB) {
	t.Helper()
	s.own(t)
	s.pg.Restart(t)
}

func (s *Server) own(t testing.TB) {
	t.Helper()
	if s.dsn != s.pg.DSN() {
		t.Fatal("kvtest: a shared server is not stopped: use Start")
	}
}

// Shared is one Postgres that the tests of a binary take in turn, so that each pays only for a database. The zero value
// is ready; TestMain calls Close after the tests have run. Tests may run in parallel: they share the server's roles,
// which all have the same password, and nothing else.
type Shared struct {
	mu   sync.Mutex
	life *life
	pg   *pgtest.Server
	n    int
}

const template = "mftiko_template"

// Take gives the test a new store, dropped when the test ends.
func (sh *Shared) Take(t testing.TB) *Server {
	t.Helper()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.pg == nil {
		l := &life{TB: t}
		pg := pgtest.Start(l)
		l.TB = nil
		if err := admin(pg, "CREATE DATABASE "+template); err != nil {
			l.end()
			t.Fatalf("kvtest: %v", err)
		}
		if err := migrate(pg.Database(template)); err != nil {
			l.end()
			t.Fatalf("kvtest: %v", err)
		}
		sh.life, sh.pg = l, pg
	}
	sh.n++
	name := fmt.Sprintf("t%d", sh.n)
	if err := admin(sh.pg, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", name, template)); err != nil {
		t.Fatalf("kvtest: %v", err)
	}
	pg := sh.pg
	t.Cleanup(func() {
		if err := admin(pg, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Logf("kvtest: %v", err)
		}
	})
	return &Server{pg: pg, dsn: pg.Database(name)}
}

// Close kills the server and removes its data.
func (sh *Shared) Close() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.life != nil {
		sh.life.end()
	}
	sh.life, sh.pg = nil, nil
}

func admin(pg *pgtest.Server, sql string) error {
	ctx, cancel := context.WithTimeout(context.Background(), setupTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, pg.DSN())
	if err != nil {
		return err
	}
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, sql)
	return err
}

// life stands in for the test that first takes a shared server: what pgtest ties to the end of a test ends with the
// Shared instead.
type life struct {
	testing.TB // nil once the server is up
	cleanups   []func()
}

func (l *life) Helper()          {}
func (l *life) Cleanup(f func()) { l.cleanups = append(l.cleanups, f) }
func (l *life) Failed() bool     { return false }

func (l *life) TempDir() string {
	dir, err := os.MkdirTemp("", "kvtest-")
	if err != nil {
		l.Fatalf("kvtest: %v", err)
	}
	l.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

func (l *life) end() {
	for _, f := range slices.Backward(l.cleanups) {
		f()
	}
	l.cleanups = nil
}
