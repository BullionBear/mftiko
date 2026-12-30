package api

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// replicaGrace is the configured grace, or the default when unset (E21-D050).
func (c Config) replicaGrace() time.Duration {
	if c.TDReplicaGrace > 0 {
		return c.TDReplicaGrace
	}
	return DefaultTDReplicaGrace
}

// warnShortReplicaGrace logs when grace is below the TD default linger (E21-D058).
// Startup continues. Equal to the default linger is not a warning.
func warnShortReplicaGrace(log zerolog.Logger, grace time.Duration) {
	if grace >= tdDefaultLinger {
		return
	}
	log.Warn().
		Str("td_replica_grace", grace.String()).
		Str("td_default_linger", tdDefaultLinger.String()).
		Msg("td_replica_grace is below the TD default linger")
}

// replicaUse is what session history says about one (td_instance, api_id).
type replicaUse struct {
	live     bool
	ended    time.Time
	hasEnded bool
}

// replicaDue is true when the account is deleted, or when the replica is not referenced and the last session end
// is strictly past td_replica_grace (E21-D056, E21-D060, E21-D062). Exactly the grace is
// not yet past. With no ended session, the replica row's created_at is the clock.
func (s *Server) replicaDue(row replicaView, uses map[replicaKey]replicaUse) bool {
	if row.Deleted != nil {
		return true
	}
	u := uses[replicaKey{inst: row.Inst, id: row.ID}]
	if u.live {
		return false
	}
	last := row.replicaCreated.UTC()
	if u.hasEnded {
		last = u.ended.UTC()
	}
	return last.Before(s.now().UTC().Add(-s.cfg.replicaGrace()))
}

// replicaUses loads every session_records row and the non-terminal specs the
// API can see (E21-D056, E21-D062). An unreadable spec is skipped.
func (s *Server) replicaUses(ctx context.Context) (map[replicaKey]replicaUse, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `
SELECT session_id, sts_instance, state, ended_at, spec_bytes
FROM session_records`)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()

	rd := s.read()
	uses := map[replicaKey]replicaUse{}
	for rows.Next() {
		var (
			sessionID, sts, state string
			ended                 *time.Time
			spec                  []byte
		)
		if err := rows.Scan(&sessionID, &sts, &state, &ended, &spec); err != nil {
			return nil, storageErr(err)
		}
		spec = append([]byte(nil), spec...)
		var parsed sessionv1.SessionSpec
		if proto.Unmarshal(spec, &parsed) != nil {
			continue
		}
		live := blocksReplica(state, ended, s.sessionRunning(rd, sts, sessionID))
		for _, a := range parsed.GetAccounts() {
			if a.GetApiId() <= 0 || a.GetTdInstance() == "" {
				continue
			}
			k := replicaKey{inst: a.GetTdInstance(), id: a.GetApiId()}
			u := uses[k]
			if live {
				u.live = true
			}
			if ended != nil && (!u.hasEnded || ended.After(u.ended)) {
				u.ended = ended.UTC()
				u.hasEnded = true
			}
			uses[k] = u
		}
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	for k := range liveReplicas(rd.view) {
		u := uses[k]
		u.live = true
		uses[k] = u
	}
	return uses, nil
}

// blocksReplica reports a session_records row that still references its accounts (E21-D062).
// A created row with no ended_at does: its end is not known, and the clock must not fall back to an
// older replica created_at. With ended_at it does only while the spec is still running or the store
// cannot be read. A closed one does not.
func blocksReplica(state string, ended *time.Time, running bool) bool {
	return state == recCreated && (ended == nil || running)
}

// sessionRunning is true when this pass cannot show that the spec is terminal (E21-D062).
// An unknown instance or an unavailable store blocks deletion. A missing spec does not.
// A missing or unreadable status counts as non-terminal.
func (s *Server) sessionRunning(rd reading, sts, sessionID string) bool {
	if _, err := s.cfg.Topology.RegionOf(sts); err != nil || !rd.ok {
		return true
	}
	if _, present := rd.view.Entries[state.SessionSpecKey(sts, sessionID)]; !present {
		return false
	}
	return !terminalStatus(rd.view, sts, sessionID)
}

// liveReplicas is the (td_instance, api_id) pairs named by a non-terminal spec
// (E21-D062). An unreadable spec is skipped. A missing or
// unreadable status counts as non-terminal.
func liveReplicas(view state.View) map[replicaKey]struct{} {
	out := map[replicaKey]struct{}{}
	for key, e := range view.Entries {
		inst, id, ok := specOf(key)
		if !ok {
			continue
		}
		var spec sessionv1.SessionSpec
		if proto.Unmarshal(e.Value, &spec) != nil {
			continue
		}
		if terminalStatus(view, inst, id) {
			continue
		}
		for _, a := range spec.GetAccounts() {
			if a.GetApiId() <= 0 || a.GetTdInstance() == "" {
				continue
			}
			out[replicaKey{inst: a.GetTdInstance(), id: a.GetApiId()}] = struct{}{}
		}
	}
	return out
}

// removeReplica deletes one replica, its row and its key, under the locks of the account's row and the replica's
// (E21-D063, E25-D017). A replica that is gone already is left. So is one of a live account whose updated_at is inside
// td_replica_grace: a session that began to use it since this pass read the in-use set has set that.
func (s *Server) removeReplica(ctx context.Context, inst string, id int64) error {
	return s.inTx(ctx, func(tx pgx.Tx, w txner) error {
		var deleted *time.Time
		if err := tx.QueryRow(ctx, `SELECT deleted_at FROM accounts WHERE api_id = $1 FOR UPDATE`, id).Scan(&deleted); err != nil {
			return storageErr(err)
		}
		// Exactly the grace is still inside it, matching replicaDue (E21-D062, E21-D063).
		tag, err := tx.Exec(ctx, `
DELETE FROM account_replicas
WHERE td_instance = $1 AND api_id = $2 AND ($3 OR updated_at < $4)`,
			inst, id, deleted != nil, s.now().UTC().Add(-s.cfg.replicaGrace()))
		if err != nil || tag.RowsAffected() == 0 {
			return storageErr(err)
		}
		_, err = txn(ctx, w, nil, []kv.Op{kv.OpDelete(state.AccountKey(inst, id))}, nil)
		return err
	})
}

// expireReplicas drops the replicas that are due (E21-D056). When the sessions cannot be read nothing is deleted.
func (s *Server) expireReplicas(ctx context.Context) {
	if err := ctx.Err(); err != nil || s.stopped() {
		return
	}
	rows, err := s.loadReplicaViews(ctx)
	if err != nil {
		if !s.quiet(err) {
			s.log.Error().Err(err).Msg("load replicas")
		}
		return
	}
	uses, err := s.replicaUses(ctx)
	if err != nil {
		if !s.quiet(err) {
			s.log.Error().Err(err).Msg("load replica sessions")
		}
		return
	}
	rows = slices.DeleteFunc(rows, func(row replicaView) bool {
		return !s.replicaDue(row, uses) || !s.reachable(row.Inst)
	})
	if len(rows) == 0 {
		return
	}
	// After the in-use read and before any delete, so a test can create a session in that window (E21-D063).
	if err := s.fireHook("replica-before-expire"); err != nil {
		return
	}
	for _, row := range rows {
		if err := s.removeReplica(ctx, row.Inst, row.ID); err != nil && !s.quiet(err) {
			s.log.Error().Err(err).Int64("api_id", row.ID).Str("td_instance", row.Inst).Msg("delete account replica")
		}
	}
}
