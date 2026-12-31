package users

import (
	"context"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// Token is one a user made for a program (E26-D008). The program sends it as a bearer and acts as the user.
type Token struct {
	ID         int64
	Name       string
	CreatedAt  time.Time
	LastUsedAt *time.Time
}

const maxTokenName = 64

// NewToken makes a token for user. secret is what the program sends; the database has only its SHA-256, so this is the one
// time it can be shown. ErrExists: user has a token of that name.
func NewToken(ctx context.Context, db DB, user, name string, now time.Time) (t Token, secret string, err error) {
	name = strings.TrimSpace(name)
	if n := utf8.RuneCountInString(name); n < 1 || n > maxTokenName || !utf8.ValidString(name) || strings.ContainsFunc(name, unicode.IsControl) {
		return Token{}, "", &InvalidError{"name", "must be 1 to 64 characters"}
	}
	secret = accessPrefix + random()
	t = Token{Name: name, CreatedAt: now}
	err = db.QueryRow(ctx, `
INSERT INTO user_tokens (user_name, name, token_sha256, created_at) VALUES ($1, $2, $3, $4)
ON CONFLICT ON CONSTRAINT user_tokens_name DO NOTHING RETURNING id`, user, name, sum(secret), now).Scan(&t.ID)
	if err = none(err); err == ErrNotFound {
		err = ErrExists
	}
	return t, secret, err
}

// Tokens is user's tokens by name.
func Tokens(ctx context.Context, db DB, user string) ([]Token, error) {
	rows, err := db.Query(ctx, `SELECT id, name, created_at, last_used_at FROM user_tokens WHERE user_name = $1 ORDER BY name`, user)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Token])
}

// DeleteToken revokes one of user's tokens and returns its name.
func DeleteToken(ctx context.Context, db DB, user string, id int64) (name string, err error) {
	err = db.QueryRow(ctx, `DELETE FROM user_tokens WHERE user_name = $1 AND id = $2 RETURNING name`, user, id).Scan(&name)
	return name, none(err)
}

// UseToken is whose token secret is, and its name, and remembers when it was used. ErrNotFound when it was revoked.
func UseToken(ctx context.Context, db DB, secret string, now time.Time) (user, name string, err error) {
	err = db.QueryRow(ctx, `UPDATE user_tokens SET last_used_at = $2 WHERE token_sha256 = $1 RETURNING user_name, name`,
		sum(secret), now).Scan(&user, &name)
	return user, name, none(err)
}
