package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
)

// Session history (E10-D031, E10-D068, E10-D073, E25-D017). A row is written with its spec: it is created while the spec
// is in the store, and closed from the transaction that deletes it. The audit pool is the one pool (E10-D048).
const (
	recCreated = "created"
	recClosed  = "closed"
	// The states a row could be in while it and its spec were written one after the other. No new row gets one, and the
	// history keeps the abandoned ones.
	recPending   = "pending"
	recAbandoned = "abandoned"

	desRunning = "running"
	desEnded   = "ended"

	// endReasonSpec is what the API records when it sets desired_state to ended (E13-D003, N3).
	endReasonSpec = "ended_by_spec"

	// idempotencyTTL is how long an Idempotency-Key is retained (E10-D068). The partial unique index
	// cannot express "newer than 24 hours", so reconcile nulls the column when the row is older.
	idempotencyTTL = 24 * time.Hour

	// reconcileEveryDefault is how often reconcile runs (E10-D070). A change of the mirror also runs a pass.
	// Config.ReconcileEvery overrides it in tests; it is not a deployment setting.
	reconcileEveryDefault = 30 * time.Second
)

const (
	idxOpenSession = "session_records_open_session_id"
	idxIdempotency = "session_records_idempotency_key"
)

const recordCols = `
id::text, session_id, sts_instance, create_revision, spec_bytes, spec_sha256,
state, desired_state, end_reason, created_by, idempotency_key,
created_at, ended_at, closed_at, state_out_digest, final_status`

const insertRecordSQL = `
INSERT INTO session_records (
    id, session_id, sts_instance, create_revision, spec_bytes, spec_sha256,
    state, desired_state, created_by, idempotency_key, created_at, api_ids
) VALUES (
    $1::uuid, $2, $3, NULL, $4, $5,
    'created', 'running', $6, $7, $8, $9
)`

// sessionRecord is one session_records row (E10-D073).
type sessionRecord struct {
	ID             string
	SessionID      string
	STS            string
	CreateRevision *int64
	Spec           []byte
	SHA            []byte
	State          string
	Desired        string
	EndReason      *string
	CreatedBy      *string
	IdempotencyKey *string
	CreatedAt      time.Time
	EndedAt        *time.Time
	ClosedAt       *time.Time
	StateOut       *string
	// Final is the statev1.SessionStatus bytes kept at close (E10-D117), or nil.
	Final []byte
}

func digestSpec(b []byte) []byte {
	sum := sha256.Sum256(b)
	return sum[:]
}

// apiIDsOfSpec is the indexed set of accounts named by a SessionSpec (E21-D069).
// Zero is proto3 unset and is dropped. Duplicates collapse. The result is ascending
// and never nil, so the INSERT stores '{}' rather than NULL.
func apiIDsOfSpec(b []byte) ([]int64, error) {
	spec := &sessionv1.SessionSpec{}
	if err := proto.Unmarshal(b, spec); err != nil {
		return nil, fmt.Errorf("api: session spec: %w", err)
	}
	seen := map[int64]struct{}{}
	ids := make([]int64, 0, len(spec.GetAccounts()))
	for _, acct := range spec.GetAccounts() {
		id := acct.GetApiId()
		if id == 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func newRecordID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("api: session record id: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

func idempotencyExpired(created, now time.Time) bool {
	return !created.After(now.Add(-idempotencyTTL))
}

func (s *Server) db() (*pgxpool.Pool, error) {
	if s == nil || s.audit == nil || s.audit.pool == nil {
		return nil, errStorage
	}
	return s.audit.pool, nil
}

func storageErr(err error) error {
	if err == nil || errors.Is(err, errStorage) {
		return err
	}
	return fmt.Errorf("%w: %w", errStorage, err)
}

func pgConstraint(err error) (string, bool) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return pgErr.ConstraintName, true
	}
	return "", false
}

func scanRecord(row pgx.Row) (sessionRecord, error) {
	var r sessionRecord
	err := row.Scan(
		&r.ID, &r.SessionID, &r.STS, &r.CreateRevision, &r.Spec, &r.SHA,
		&r.State, &r.Desired, &r.EndReason, &r.CreatedBy, &r.IdempotencyKey,
		&r.CreatedAt, &r.EndedAt, &r.ClosedAt, &r.StateOut, &r.Final,
	)
	return r, err
}

func (s *Server) recordByIdempotency(ctx context.Context, key string) (*sessionRecord, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	row := pool.QueryRow(ctx, `SELECT `+recordCols+` FROM session_records WHERE idempotency_key = $1`, key)
	rec, err := scanRecord(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, storageErr(err)
	}
	return &rec, nil
}

// idempotencyRow returns the live row for key. A key older than 24 hours is cleared and reported
// as absent, so the next insert may use it (E10-D068).
func (s *Server) idempotencyRow(ctx context.Context, key string) (*sessionRecord, error) {
	rec, err := s.recordByIdempotency(ctx, key)
	if err != nil || rec == nil {
		return rec, err
	}
	if !idempotencyExpired(rec.CreatedAt, s.now()) {
		return rec, nil
	}
	if err := s.clearIdempotency(ctx, rec.ID, key); err != nil {
		return nil, err
	}
	return nil, nil
}

func (s *Server) clearIdempotency(ctx context.Context, id, key string) error {
	pool, err := s.db()
	if err != nil {
		return err
	}
	cutoff := s.now().UTC().Add(-idempotencyTTL)
	_, err = pool.Exec(ctx, `
UPDATE session_records SET idempotency_key = NULL
WHERE id = $1::uuid AND idempotency_key = $2 AND created_at <= $3`, id, key, cutoff)
	return storageErr(err)
}

func (s *Server) expireIdempotency(ctx context.Context, cutoff time.Time) error {
	pool, err := s.db()
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `
UPDATE session_records SET idempotency_key = NULL
WHERE idempotency_key IS NOT NULL AND created_at <= $1`, cutoff)
	return storageErr(err)
}

// insertRecord writes the row of a new session, r, and fills in its id. A session_id that an open row has is errConflict,
// so that the caller draws another. An Idempotency-Key that a row has is errKeyTaken: another request with it committed
// since the caller looked. create_revision is left for setCreateRevision, because the store is written after the rows.
func (s *Server) insertRecord(ctx context.Context, tx pgx.Tx, r *sessionRecord) error {
	apiIDs, err := apiIDsOfSpec(r.Spec)
	if err != nil {
		return err
	}
	if r.ID, err = newRecordID(); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, insertRecordSQL, r.ID, r.SessionID, r.STS, r.Spec, r.SHA, r.CreatedBy, r.IdempotencyKey, r.CreatedAt, apiIDs)
	switch name, _ := pgConstraint(err); name {
	case idxOpenSession:
		return fmt.Errorf("%w: session %s exists", errConflict, r.SessionID)
	case idxIdempotency:
		return errKeyTaken
	}
	return storageErr(err)
}

// setCreateRevision completes the row that insertRecord wrote in this transaction, with what the store said.
func (s *Server) setCreateRevision(ctx context.Context, tx pgx.Tx, r *sessionRecord, rev int64) error {
	r.CreateRevision = &rev
	_, err := tx.Exec(ctx, `UPDATE session_records SET create_revision = $2 WHERE id = $1::uuid`, r.ID, rev)
	return storageErr(err)
}

// recordOf is the row of the session whose spec was created at createRev (E10-D042), or nil.
func (s *Server) recordOf(ctx context.Context, sessionID string, createRev int64) (*sessionRecord, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rec, err := scanRecord(pool.QueryRow(ctx, `SELECT `+recordCols+` FROM session_records
WHERE session_id = $1 AND create_revision = $2`, sessionID, createRev))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, storageErr(err)
	}
	return &rec, nil
}

// recordAt is recordOf among rows that were already read.
func recordAt(rows []sessionRecord, sessionID string, createRev int64) *sessionRecord {
	for i := range rows {
		if r := &rows[i]; r.SessionID == sessionID && r.CreateRevision != nil && *r.CreateRevision == createRev {
			return r
		}
	}
	return nil
}

// recordsForSessionAll is every generation of sessionID, closed rows included (E10-D007, E10-D084).
func (s *Server) recordsForSessionAll(ctx context.Context, sessionID string) ([]sessionRecord, error) {
	return s.recordsWhere(ctx, `session_id = $1`, sessionID)
}

// recordsBySessionIDs is every generation of each id. An empty list does not touch Postgres.
func (s *Server) recordsBySessionIDs(ctx context.Context, ids []string) ([]sessionRecord, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	return s.recordsWhere(ctx, `session_id = ANY($1)`, ids)
}

// recordByID is one session_records row. A missing row is errNotFound.
func (s *Server) recordByID(ctx context.Context, id string) (*sessionRecord, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	row := pool.QueryRow(ctx, `SELECT `+recordCols+` FROM session_records WHERE id = $1::uuid`, id)
	rec, err := scanRecord(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, storageErr(err)
	}
	return &rec, nil
}

// recordPage is the /session-records query. keep drops rows the SQL cannot
// express (the strategy id); the cursor is the last row the caller returns,
// so skipped rows do not end the page early (E10-D097).
type recordPage struct {
	limit                int
	sessionID, createdBy *string
	after, before        *time.Time
	cursorAt             *time.Time
	cursorID             *string
	apiID                *int64
	keep                 func(sessionRecord) bool
}

func (s *Server) pageSessionRecords(ctx context.Context, q recordPage) ([]sessionRecord, bool, error) {
	pool, err := s.db()
	if err != nil {
		return nil, false, err
	}
	rows, err := pool.Query(ctx, `
SELECT `+recordCols+`
FROM session_records
WHERE ($1::text IS NULL OR session_id = $1)
  AND ($2::text IS NULL OR created_by = $2)
  AND ($3::timestamptz IS NULL OR created_at > $3)
  AND ($4::timestamptz IS NULL OR created_at < $4)
  AND (
    $5::timestamptz IS NULL
    OR created_at < $5
    OR (created_at = $5 AND id < $6::uuid)
  )
  AND ($7::bigint IS NULL OR api_ids @> ARRAY[$7]::bigint[])
ORDER BY created_at DESC, id DESC`,
		q.sessionID, q.createdBy, q.after, q.before, q.cursorAt, q.cursorID, q.apiID)
	if err != nil {
		return nil, false, storageErr(err)
	}
	defer rows.Close()
	var out []sessionRecord
	more := false
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			return nil, false, storageErr(err)
		}
		if q.keep != nil && !q.keep(rec) {
			continue
		}
		if q.limit > 0 && len(out) == q.limit {
			more = true
			break
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, false, storageErr(err)
	}
	if out == nil {
		out = []sessionRecord{}
	}
	return out, more, nil
}

func (s *Server) recordsWhere(ctx context.Context, where string, arg any) ([]sessionRecord, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `SELECT `+recordCols+` FROM session_records WHERE `+where, arg)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	var out []sessionRecord
	for rows.Next() {
		rec, err := scanRecord(rows)
		if err != nil {
			return nil, storageErr(err)
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	return out, nil
}

// endRecord says that the session was asked to end (E13-D003): spec is its new spec. The first time it ended stays. nil is
// a spec without a record, which the API did not write (E10-D072).
func (s *Server) endRecord(ctx context.Context, tx pgx.Tx, sessionID string, createRev int64, spec []byte) (*sessionRecord, error) {
	rec, err := scanRecord(tx.QueryRow(ctx, `
UPDATE session_records SET
    spec_bytes = $3,
    spec_sha256 = $4,
    desired_state = 'ended',
    end_reason = COALESCE(end_reason, $5),
    ended_at = COALESCE(ended_at, $6)
WHERE session_id = $1 AND create_revision = $2 AND state = 'created'
RETURNING `+recordCols, sessionID, createRev, spec, digestSpec(spec), endReasonSpec, s.now().UTC()))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, storageErr(err)
	}
	return &rec, nil
}

// closeRecord keeps the last status of item in its record and closes it (E10-D031, E10-D117). Spec bytes stay as they are.
// The record is the one of item's spec; without a spec it is the latest generation, which may be closed already: the STS
// pushed state_out after the spec was gone, and this later status replaces the earlier one (E10-D082). No record is
// errNoRecord.
func (s *Server) closeRecord(ctx context.Context, tx pgx.Tx, item *retainItem) error {
	ended := s.now().UTC()
	if item.updated > 0 {
		ended = time.Unix(0, item.updated).UTC()
	}
	var createRev *int64
	if item.hasSpec {
		createRev = &item.spec.CreateRevision
	}
	tag, err := tx.Exec(ctx, `
UPDATE session_records SET
    state = 'closed',
    closed_at = COALESCE(closed_at, $4),
    ended_at = COALESCE(ended_at, $5),
    end_reason = COALESCE(end_reason, NULLIF($6, '')),
    state_out_digest = COALESCE(NULLIF($7, ''), state_out_digest),
    final_status = COALESCE($8, final_status)
WHERE id = (
    SELECT id FROM session_records
    WHERE session_id = $1 AND sts_instance = $2 AND create_revision = COALESCE($3, create_revision)
    ORDER BY created_at DESC LIMIT 1
)`, item.id, item.sts, createRev, s.now().UTC(), ended, item.reason, item.digest, nilIfEmpty(item.final))
	if err != nil {
		return storageErr(err)
	}
	if tag.RowsAffected() == 0 {
		return errNoRecord
	}
	return nil
}

// nilIfEmpty sends SQL NULL for an absent status, so COALESCE keeps the stored one.
func nilIfEmpty(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

// retiredTimes is retired_instances as instance → retired_at (E12-D033, E21-D083).
// The table holds one row per retired instance, so it is read whole.
func (s *Server) retiredTimes(ctx context.Context) (map[string]time.Time, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `SELECT instance, retired_at FROM retired_instances`)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var (
			inst string
			at   time.Time
		)
		if err := rows.Scan(&inst, &at); err != nil {
			return nil, storageErr(err)
		}
		out[inst] = at
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	return out, nil
}
