package migrations

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/pgtest"
)

// TestUsers is what migrations 0016 and 0017 themselves refuse. What the API does with the tables is tested in internal/api.
func TestUsers(t *testing.T) {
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

	const user = `INSERT INTO users VALUES ($1, 'x', now(), now())`
	const identity = `INSERT INTO user_identities VALUES ($1, $2, $3, 'x', now())`
	const session = `INSERT INTO user_sessions VALUES (decode($1, 'hex'), 'yite', now(), now())`
	const access = `INSERT INTO user_tokens (user_name, name, token_sha256, created_at) VALUES ($1, $2, decode($3, 'hex'), now())`
	token := strings.Repeat("ab", 32) // a SHA-256 in hex
	for _, tc := range []struct {
		name, sql string
		args      []any
		ok        bool
	}{
		{"a user", user, []any{"yite"}, true},
		{"the same in capitals", user, []any{"YITE"}, false},
		{"a name with a space", user, []any{"yi te"}, false},
		{"another user", user, []any{"bea@example.com"}, true},
		{"an identity", identity, []any{"google", "1", "yite"}, true},
		{"a second one at the same provider", identity, []any{"google", "2", "yite"}, false},
		{"one that is linked", identity, []any{"google", "1", "bea@example.com"}, false},
		{"one of nobody", identity, []any{"discord", "1", "nobody"}, false},
		{"a session", session, []any{token}, true},
		{"a session by its token", session, []any{"abcd"}, false},
		{"a token", access, []any{"yite", "pms", token}, true},
		{"another of the same name", access, []any{"yite", "pms", strings.Repeat("cd", 32)}, false},
		{"the same token", access, []any{"yite", "bot", token}, false},
		{"one with no name", access, []any{"yite", "", strings.Repeat("cd", 32)}, false},
		{"one of nobody", access, []any{"nobody", "pms", strings.Repeat("cd", 32)}, false},
	} {
		if _, err := conn.Exec(ctx, tc.sql, tc.args...); (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	var left int
	if _, err := conn.Exec(ctx, `DELETE FROM users WHERE name = 'yite'`); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM user_sessions) + (SELECT count(*) FROM user_identities) + (SELECT count(*) FROM user_tokens)`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("%d rows of a user who is gone, %v", left, err)
	}
	apply(t, ctx, conn, "0017_tokens.down.sql")
	apply(t, ctx, conn, "0016_users.down.sql")
	apply(t, ctx, conn, "0016_users.up.sql")
	apply(t, ctx, conn, "0017_tokens.up.sql")
}
