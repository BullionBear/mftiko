package kv

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// What an operator does to the store, as the owner: cmd/mftiko-store is the caller.

// RestoreMargin is how far Raise moves the revision and the epochs unless told otherwise: more than anyone writes, or
// campaigns, between a backup and its restore.
const RestoreMargin = 1_000_000_000

// ErrNotEmpty: Load found a store that was used.
var ErrNotEmpty = errors.New("kv: the store is not empty")

// Load fills a new store with what another one held (E25-D012): the keys with the revisions and versions they had, and
// the epoch each instance had reached, which its next leader goes on from. The store then continues from revision, and
// has forgotten every deletion before it. It is one transaction: a store that was used is ErrNotEmpty, and nothing is
// half loaded.
func Load(ctx context.Context, conn *pgx.Conn, revision int64, kvs []*KeyValue, epochs map[string]int64) error {
	for _, k := range kvs {
		if k.CreateRevision <= 0 || k.Version <= 0 || k.ModRevision < k.CreateRevision || k.ModRevision > revision {
			return fmt.Errorf("kv: load: %s has create revision %d, mod revision %d, version %d in a store at %d",
				k.Key, k.CreateRevision, k.ModRevision, k.Version, revision)
		}
	}
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		var used bool
		if err := tx.QueryRow(ctx, `SELECT cp.lock() > 1 OR EXISTS (SELECT FROM cp.kv) OR EXISTS (SELECT FROM cp.lease)`).Scan(&used); err != nil {
			return err
		}
		if used {
			return ErrNotEmpty
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"cp", "kv"}, []string{"key", "value", "create_rev", "mod_rev", "version"},
			pgx.CopyFromSlice(len(kvs), func(i int) ([]any, error) {
				k := kvs[i]
				val := k.Value
				if val == nil {
					val = []byte{}
				}
				return []any{k.Key, val, k.CreateRevision, k.ModRevision, k.Version}, nil
			})); err != nil {
			return err
		}
		for inst, epoch := range epochs {
			if _, err := tx.Exec(ctx, `INSERT INTO cp.lease (inst, epoch) VALUES ($1, $2)`, inst, epoch); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `UPDATE cp.meta SET rev = $1, compacted = $1`, max(revision, 1))
		return err
	})
	if err != nil {
		return fmt.Errorf("kv: load: %w", err)
	}
	return nil
}

// Raise moves the revision and every epoch up by by, ends every lease and gives the store another ID (E25-D011). It is
// for a database that was just restored from a backup, before anything uses it. It returns the new revision.
func Raise(ctx context.Context, conn *pgx.Conn, by int64) (int64, error) {
	var rev int64
	if err := conn.QueryRow(ctx, `SELECT cp.raise($1)`, by).Scan(&rev); err != nil {
		return 0, fmt.Errorf("kv: raise: %w", err)
	}
	return rev, nil
}

// Status is the state of the store itself.
type Status struct {
	ID        string
	Revision  int64
	Compacted int64
	Keys      int64
	Leases    []LeaseStatus // by instance
}

// LeaseStatus is one instance's lease. Who is the last holder; Held says whether it still holds it, for Left more.
type LeaseStatus struct {
	Inst  string
	Epoch int64
	Who   string
	Held  bool
	Left  time.Duration
}

// ReadStatus reads the store's state.
func ReadStatus(ctx context.Context, conn *pgx.Conn) (*Status, error) {
	var st Status
	if err := conn.QueryRow(ctx, `SELECT m.id::text, m.rev, m.compacted, (SELECT count(*) FROM cp.kv WHERE deleted_at IS NULL) FROM cp.meta m`).
		Scan(&st.ID, &st.Revision, &st.Compacted, &st.Keys); err != nil {
		return nil, fmt.Errorf("kv: status: %w", err)
	}
	rows, err := conn.Query(ctx, `SELECT inst, epoch, who, coalesce(expires_at > clock_timestamp(), false),
	coalesce(extract(epoch FROM expires_at - clock_timestamp()), 0)::float8 FROM cp.lease`)
	if err != nil {
		return nil, fmt.Errorf("kv: status: %w", err)
	}
	st.Leases, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (LeaseStatus, error) {
		var l LeaseStatus
		var left float64
		err := row.Scan(&l.Inst, &l.Epoch, &l.Who, &l.Held, &left)
		l.Left = max(0, time.Duration(left*float64(time.Second)))
		return l, err
	})
	if err != nil {
		return nil, fmt.Errorf("kv: status: %w", err)
	}
	slices.SortFunc(st.Leases, func(a, b LeaseStatus) int {
		if a.Inst < b.Inst {
			return -1
		}
		return 1
	})
	return &st, nil
}

// DropRole ends role's sessions, takes its permissions and drops it. A role that is not there is no error.
func DropRole(ctx context.Context, conn *pgx.Conn, role string) error {
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM cp.perm WHERE role = $1`, role); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, fmt.Sprintf(`DROP ROLE IF EXISTS %s`, pgx.Identifier{role}.Sanitize()))
		return err
	})
	if err == nil {
		_, err = conn.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, role)
	}
	if err != nil {
		return fmt.Errorf("kv: drop role %s: %w", role, err)
	}
	return nil
}
