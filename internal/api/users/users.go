// Package users is the people who sign in to the API: their passwords, their sessions, the Google or Discord
// accounts linked to them, and the tokens they made for programs (E26-D001–E26-D004, E26-D008). It is the only code that touches those tables; internal/api serves them
// over HTTP, and mftiko-user is the operator's way in when nobody can sign in.
package users

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/crypto/bcrypt"
)

// DB is a *pgx.Conn or a *pgxpool.Pool.
type DB interface {
	Begin(ctx context.Context) (pgx.Tx, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

var (
	// ErrNotFound: no such user, session, identity or pending sign-in.
	ErrNotFound = errors.New("users: not found")
	// ErrExists: First was called and there is an account already, or NewToken and there is a token of that name.
	ErrExists = errors.New("users: exists already")
	// ErrWrongPassword does not say whether the user exists.
	ErrWrongPassword = errors.New("users: wrong username or password")
	// ErrLinked: the Google or Discord account belongs to another user.
	ErrLinked = errors.New("users: linked to another user")
)

// Limits of a password (E26-D003). bcrypt reads no more than 72 bytes and refuses a longer one.
const (
	MinPassword = 8
	maxPassword = 72
)

// PasswordCost is bcrypt's cost of a new password, about a quarter of a second. Tests lower it.
var PasswordCost = 12

// InvalidError is a name or a password that cannot be used. Reason never quotes it.
type InvalidError struct{ Field, Reason string }

func (e *InvalidError) Error() string { return e.Field + " " + e.Reason }

var nameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,63}$`)

func checkName(name string) error {
	if !nameRE.MatchString(name) {
		return &InvalidError{"username", "must be 1 to 64 letters, digits, or . _ @ -, starting with a letter or a digit"}
	}
	return nil
}

func hash(password string) (string, error) {
	if utf8.RuneCountInString(password) < MinPassword {
		return "", &InvalidError{"password", fmt.Sprintf("must be at least %d characters", MinPassword)}
	}
	if len(password) > maxPassword {
		return "", &InvalidError{"password", fmt.Sprintf("must be at most %d bytes", maxPassword)}
	}
	h, err := bcrypt.GenerateFromPassword([]byte(password), PasswordCost)
	return string(h), err
}

// nobody is what the password of a user who does not exist is compared with, so that the answer takes as long.
var nobody = sync.OnceValue(func() []byte {
	h, _ := bcrypt.GenerateFromPassword([]byte("nobody has this password"), PasswordCost)
	return h
})

// Any reports whether there is an account.
func Any(ctx context.Context, db DB) (bool, error) {
	var any bool
	err := db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM users)`).Scan(&any)
	return any, err
}

// First creates the first account, and only the first: ErrExists once there is any (E26-D001).
func First(ctx context.Context, db DB, name, password string, now time.Time) error {
	if err := checkName(name); err != nil {
		return err
	}
	h, err := hash(password)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// Two of these at once must not both find the table empty.
		if _, err := tx.Exec(ctx, `LOCK TABLE users IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
INSERT INTO users (name, password_hash, created_at, password_at)
SELECT $1, $2, $3, $3 WHERE NOT EXISTS (SELECT FROM users)`, name, h, now)
		if err == nil && tag.RowsAffected() == 0 {
			err = ErrExists
		}
		return err
	})
}

// Set gives name a password, creating the user if there is none, and signs the user out everywhere. It returns the name
// as it is stored.
func Set(ctx context.Context, db DB, name, password string, now time.Time) (stored string, created bool, err error) {
	if err := checkName(name); err != nil {
		return "", false, err
	}
	h, err := hash(password)
	if err != nil {
		return "", false, err
	}
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// xmax is 0 in a row this statement inserted.
		if err := tx.QueryRow(ctx, `
INSERT INTO users (name, password_hash, created_at, password_at) VALUES ($1, $2, $3, $3)
ON CONFLICT (lower(name)) DO UPDATE SET password_hash = excluded.password_hash, password_at = excluded.password_at
RETURNING name, xmax = 0`, name, h, now).Scan(&stored, &created); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM user_sessions WHERE user_name = $1`, stored)
		return err
	})
	return stored, created, err
}

// Delete removes the user with its sessions and links.
func Delete(ctx context.Context, db DB, name string) error {
	return one(db.Exec(ctx, `DELETE FROM users WHERE lower(name) = lower($1)`, name))
}

// User is one account, for people to read.
type User struct {
	Name       string
	CreatedAt  time.Time
	PasswordAt time.Time
	Linked     []string
}

// List is every account by name.
func List(ctx context.Context, db DB) ([]User, error) {
	rows, err := db.Query(ctx, `
SELECT u.name, u.created_at, u.password_at,
       coalesce(array_agg(i.provider || ' ' || i.label ORDER BY i.provider) FILTER (WHERE i.provider IS NOT NULL), '{}')
FROM users u LEFT JOIN user_identities i ON i.user_name = u.name
GROUP BY u.name ORDER BY u.name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[User])
}

// Authenticate checks a password and returns the user's name as it is stored, or ErrWrongPassword.
func Authenticate(ctx context.Context, db DB, name, password string) (string, error) {
	stored, _, err := verify(ctx, db, name, password)
	return stored, err
}

func verify(ctx context.Context, db DB, name, password string) (stored, hash string, err error) {
	err = db.QueryRow(ctx, `SELECT name, password_hash FROM users WHERE lower(name) = lower($1)`, name).Scan(&stored, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		_ = bcrypt.CompareHashAndPassword(nobody(), []byte(password))
		return "", "", ErrWrongPassword
	}
	if err != nil {
		return "", "", err
	}
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) != nil {
		return "", "", ErrWrongPassword
	}
	return stored, hash, nil
}

// ChangePassword replaces the password of a user who knows the current one, and ends every session but keep.
func ChangePassword(ctx context.Context, db DB, name, current, next, keep string, now time.Time) error {
	stored, old, err := verify(ctx, db, name, current)
	if err != nil {
		return err
	}
	h, err := hash(next)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		// Not if somebody changed it since it was checked.
		if err := one(tx.Exec(ctx, `UPDATE users SET password_hash = $3, password_at = $4 WHERE name = $1 AND password_hash = $2`,
			stored, old, h, now)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM user_sessions WHERE user_name = $1 AND token_sha256 <> $2`, stored, sum(keep))
		return err
	})
}

// one turns a statement that touched no row into ErrNotFound.
func one(tag pgconn.CommandTag, err error) error {
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}
