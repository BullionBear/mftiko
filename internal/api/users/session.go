package users

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// SessionTTL is how long a sign-in lasts (E26-D002). It does not slide: 30 days after signing in, sign in again.
const SessionTTL = 30 * 24 * time.Hour

// oauthTTL is how long somebody may take at the provider.
const oauthTTL = 10 * time.Minute

// The prefixes tell a session from a token somebody made, and both from the static tokens of the API's config, without
// asking the database.
const (
	sessionPrefix = "mfs_"
	accessPrefix  = "mft_"
)

const randomLen = 43 // 32 bytes in base64url

func random() string {
	var b [32]byte
	rand.Read(b[:]) // never fails: crypto/rand ends the process instead
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func sum(token string) []byte {
	h := sha256.Sum256([]byte(token))
	return h[:]
}

// IsSession reports whether s has the form of what NewSession returns, and IsToken of what NewToken does.
func IsSession(s string) bool { return hasForm(s, sessionPrefix) }
func IsToken(s string) bool   { return hasForm(s, accessPrefix) }

func hasForm(s, prefix string) bool {
	return len(s) == len(prefix)+randomLen && strings.HasPrefix(s, prefix)
}

// NewSession signs name in. The token is what the client keeps; the database has only its SHA-256.
func NewSession(ctx context.Context, db DB, name string, now time.Time) (token string, expires time.Time, err error) {
	if _, err := db.Exec(ctx, `DELETE FROM user_sessions WHERE expires_at <= $1`, now); err != nil {
		return "", time.Time{}, err
	}
	token = sessionPrefix + random()
	expires = now.Add(SessionTTL).UTC().Truncate(time.Second) // a cookie has no fractions
	_, err = db.Exec(ctx, `INSERT INTO user_sessions (token_sha256, user_name, created_at, expires_at) VALUES ($1, $2, $3, $4)`,
		sum(token), name, now, expires)
	return token, expires, err
}

// Session is who token signed in, or ErrNotFound when it has ended.
func Session(ctx context.Context, db DB, token string, now time.Time) (name string, expires time.Time, err error) {
	err = db.QueryRow(ctx, `SELECT user_name, expires_at FROM user_sessions WHERE token_sha256 = $1 AND expires_at > $2`,
		sum(token), now).Scan(&name, &expires)
	return name, expires, none(err)
}

// EndSession signs token out. One that has ended already is not an error.
func EndSession(ctx context.Context, db DB, token string) error {
	_, err := db.Exec(ctx, `DELETE FROM user_sessions WHERE token_sha256 = $1`, sum(token))
	return err
}

// Identity is an account at Google or Discord. Subject is the provider's id for it, Label what a person knows it by.
type Identity struct {
	Provider string
	Subject  string
	Label    string
	LinkedAt time.Time
}

// Identities is what is linked to name.
func Identities(ctx context.Context, db DB, name string) ([]Identity, error) {
	rows, err := db.Query(ctx, `SELECT provider, subject, label, linked_at FROM user_identities WHERE user_name = $1 ORDER BY provider`, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Identity])
}

// ByIdentity is the user an identity signs in as, or ErrNotFound.
func ByIdentity(ctx context.Context, db DB, id Identity) (name string, err error) {
	err = db.QueryRow(ctx, `SELECT user_name FROM user_identities WHERE provider = $1 AND subject = $2`, id.Provider, id.Subject).Scan(&name)
	return name, none(err)
}

// Link lets id sign in as name, in place of the one name had at that provider. ErrLinked if it is another user's.
func Link(ctx context.Context, db DB, name string, id Identity, now time.Time) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM user_identities WHERE user_name = $1 AND provider = $2`, name, id.Provider); err != nil {
			return err
		}
		err := one(tx.Exec(ctx, `
INSERT INTO user_identities (provider, subject, user_name, label, linked_at) VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (provider, subject) DO NOTHING`, id.Provider, id.Subject, name, id.Label, now))
		if errors.Is(err, ErrNotFound) {
			return ErrLinked
		}
		return err
	})
}

// Unlink takes name's identity at provider away. The sessions it started go on.
func Unlink(ctx context.Context, db DB, name, provider string) error {
	return one(db.Exec(ctx, `DELETE FROM user_identities WHERE user_name = $1 AND provider = $2`, name, provider))
}

// Pending is an OAuth sign-in that has gone to the provider. LinkUser is empty for a sign-in.
type Pending struct {
	Provider string
	LinkUser string
	Verifier string // PKCE code_verifier
	Next     string // where in the console to go afterwards
}

// StartOAuth remembers p, with a new Verifier, and returns it and the state to send along.
func StartOAuth(ctx context.Context, db DB, p Pending, now time.Time) (state string, _ Pending, err error) {
	if _, err := db.Exec(ctx, `DELETE FROM oauth_states WHERE expires_at <= $1`, now); err != nil {
		return "", p, err
	}
	state, p.Verifier = random(), random()
	_, err = db.Exec(ctx, `
INSERT INTO oauth_states (state_sha256, provider, link_user, verifier, next, expires_at)
VALUES ($1, $2, nullif($3, ''), $4, $5, $6)`, sum(state), p.Provider, p.LinkUser, p.Verifier, p.Next, now.Add(oauthTTL))
	return state, p, err
}

// FinishOAuth takes the pending sign-in of state. It is there once: ErrNotFound the second time, and once it is too old.
func FinishOAuth(ctx context.Context, db DB, state string, now time.Time) (p Pending, err error) {
	var expires time.Time
	err = db.QueryRow(ctx, `
DELETE FROM oauth_states WHERE state_sha256 = $1
RETURNING provider, coalesce(link_user, ''), verifier, next, expires_at`, sum(state)).
		Scan(&p.Provider, &p.LinkUser, &p.Verifier, &p.Next, &expires)
	if err == nil && !now.Before(expires) {
		return Pending{}, ErrNotFound
	}
	return p, none(err)
}

func none(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}
