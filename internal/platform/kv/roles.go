package kv

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// Role is a Postgres role that one process logs in as, and what it may touch (E25-D009).
type Role struct {
	Name        string       `json:"name"`
	Permissions []Permission `json:"permissions"`
}

// Permission is one key, or the range [Key, RangeEnd), that a role may read, or read and write.
type Permission struct {
	Key      string `json:"key"`
	RangeEnd string `json:"range_end,omitempty"`
	Write    bool   `json:"write"` // read and write; false is read only
}

// What every role is held to. They stop a process that misbehaves from holding up the others, who wait for the same
// row; they are not a defence against one that wants to: a session can change its own timeouts.
const (
	RoleConnections      = 12 // an agent has 6 at most, and the next one starts before the last one's are gone
	RoleStatementTimeout = 5 * time.Second
	RoleIdleInTxTimeout  = 5 * time.Second
)

// RoleChange is what ApplyRoles did, or found, for one role.
type RoleChange struct {
	Name    string
	Created bool // it was missing
	Extra   bool // it is not among the roles asked for, and may no longer read or write anything; it still exists
}

// ApplyRoles makes the store's roles and permissions those of roles, in one transaction, as the owner. A role that is
// missing is created with password(name); one that exists keeps its password. The permissions are replaced as a whole,
// so what is no longer listed is gone at the commit. A role is never dropped: a former one is reported as Extra.
//
// A role that could step around the permissions, a superuser or a member of the owner, is refused.
func ApplyRoles(ctx context.Context, conn *pgx.Conn, roles []Role, password func(name string) (string, error)) ([]RoleChange, error) {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("kv: roles: %w", err)
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	// Two runs at once would both find a role missing. Roles are the server's, not the database's; so is this lock's
	// key, but not the lock: runs against two databases of one server are the operator's to keep apart.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('mftiko-store'), 2)`); err != nil {
		return nil, fmt.Errorf("kv: roles: %w", err)
	}
	var changes []RoleChange
	names := make([]string, len(roles))
	for i, r := range roles {
		names[i] = r.Name
		ch, err := ensureRole(ctx, tx, r.Name, password)
		if err != nil {
			return nil, err
		}
		changes = append(changes, ch)
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT role FROM cp.perm WHERE role <> ALL ($1) ORDER BY role`, names)
	if err != nil {
		return nil, fmt.Errorf("kv: roles: %w", err)
	}
	former, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("kv: roles: %w", err)
	}
	for _, name := range former {
		changes = append(changes, RoleChange{Name: name, Extra: true})
	}
	if _, err := tx.Exec(ctx, `DELETE FROM cp.perm`); err != nil {
		return nil, fmt.Errorf("kv: permissions: %w", err)
	}
	for _, r := range roles {
		for _, p := range r.Permissions {
			if _, err := tx.Exec(ctx, `INSERT INTO cp.perm (role, key, range_end, write) VALUES ($1, $2, $3, $4)`,
				r.Name, p.Key, p.RangeEnd, p.Write); err != nil {
				return nil, fmt.Errorf("kv: permission of %s on %s: %w", r.Name, p.Key, err)
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("kv: roles: %w", err)
	}
	slices.SortStableFunc(changes, func(a, b RoleChange) int { return cmp.Compare(a.Name, b.Name) })
	return changes, nil
}

func ensureRole(ctx context.Context, tx pgx.Tx, name string, password func(string) (string, error)) (RoleChange, error) {
	ch := RoleChange{Name: name}
	if len(name) > 63 {
		return ch, fmt.Errorf("kv: role %s: Postgres would cut a name longer than 63 bytes", name)
	}
	id := pgx.Identifier{name}.Sanitize()
	var super, owns bool
	err := tx.QueryRow(ctx, `SELECT r.rolsuper, pg_has_role(r.oid, n.nspowner, 'MEMBER')
FROM pg_roles r, pg_namespace n WHERE r.rolname = $1 AND n.nspname = 'cp'`, name).Scan(&super, &owns)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		pw, err := password(name)
		if err != nil {
			return ch, fmt.Errorf("kv: password of %s: %w", name, err)
		}
		if pw == "" {
			return ch, fmt.Errorf("kv: password of %s is empty", name)
		}
		// The verifier, not the password: a statement can end up in the server's log.
		v, err := scramVerifier(pw)
		if err != nil {
			return ch, err
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`CREATE ROLE %s LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION PASSWORD '%s'`, id, v)); err != nil {
			return ch, fmt.Errorf("kv: create role %s: %w", name, err)
		}
		ch.Created = true
	case err != nil:
		return ch, fmt.Errorf("kv: role %s: %w", name, err)
	case super || owns:
		return ch, fmt.Errorf("kv: role %s is a superuser or a member of the owner: the store would not check it", name)
	}
	for _, set := range []string{
		fmt.Sprintf(`ALTER ROLE %s CONNECTION LIMIT %d`, id, RoleConnections),
		fmt.Sprintf(`ALTER ROLE %s SET statement_timeout = %d`, id, RoleStatementTimeout.Milliseconds()),
		fmt.Sprintf(`ALTER ROLE %s SET idle_in_transaction_session_timeout = %d`, id, RoleIdleInTxTimeout.Milliseconds()),
	} {
		if _, err := tx.Exec(ctx, set); err != nil {
			return ch, fmt.Errorf("kv: role %s: %w", name, err)
		}
	}
	return ch, nil
}

// SetPassword gives an existing role another password. Sessions that are open stay.
func SetPassword(ctx context.Context, conn *pgx.Conn, name, password string) error {
	if password == "" {
		return fmt.Errorf("kv: password of %s is empty", name)
	}
	v, err := scramVerifier(password)
	if err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf(`ALTER ROLE %s PASSWORD '%s'`, pgx.Identifier{name}.Sanitize(), v)); err != nil {
		return fmt.Errorf("kv: password of %s: %w", name, err)
	}
	return nil
}

// scramVerifier is what Postgres stores of a SCRAM-SHA-256 password (RFC 5803, RFC 7677). The password is taken as it
// is: SASLprep changes nothing in ASCII, and the ones mftiko-store makes are hexadecimal.
func scramVerifier(password string) (string, error) {
	const iterations = 4096
	for _, c := range []byte(password) {
		if c < 0x20 || c > 0x7e {
			return "", errors.New("kv: a password must be printable ASCII")
		}
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	salted, err := pbkdf2.Key(sha256.New, password, salt, iterations, sha256.Size)
	if err != nil {
		return "", err
	}
	mac := func(key []byte, s string) []byte {
		m := hmac.New(sha256.New, key)
		m.Write([]byte(s))
		return m.Sum(nil)
	}
	stored := sha256.Sum256(mac(salted, "Client Key"))
	b64 := base64.StdEncoding.EncodeToString
	return fmt.Sprintf("SCRAM-SHA-256$%d:%s$%s:%s", iterations, b64(salt), b64(stored[:]), b64(mac(salted, "Server Key"))), nil
}
