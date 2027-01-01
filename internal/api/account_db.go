package api

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/accountkey"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// minSealedCredentials is the shortest sealbox: 9-byte header plus NaCl's anonymous overhead.
// migration 0009 checks the same length (E21-D028).
const minSealedCredentials = 57

// accountCols are the columns scanAccount reads, from accounts under the alias a. Every query that ends in a key of the
// store goes through it: one that left a column out would quietly take, say, the declared worker off an account.
const accountCols = `a.api_id, a.kind, a.name, a.settings, a.enabled, a.exch_account_uid, a.created_at, a.updated_at,
       a.deleted_at, a.revision, coalesce(a.exchange, ''),
       coalesce(a.worker_repository, ''), coalesce(a.worker_code, ''), coalesce(a.worker_params, ''),
       coalesce(a.api_key_hint, ''), a.credentials_changed_at`

// accountPublic is one accounts row without its credentials (E10-D063). KeyHint is all it says of them (E21-D088).
// Exchange is filled from the registry (E21-D031), and from the table for a kind the registry does not have (E24-D024).
// The row has no td_instance and no region (E21-D052, E21-D054).
type accountPublic struct {
	ID       int64
	Kind     string
	Name     string
	Cancel   uint32
	Enabled  bool
	UID      string
	Exchange string
	Created  time.Time
	Updated  time.Time
	Deleted  *time.Time
	Revision int64
	Worker   *accountWorker // the declared TD implementation; nil is the built-in one (E24-D023)
	KeyHint  string         // "" until runKeyHints has been there
	KeySet   *time.Time     // when the credentials were last set; nil is not recorded
}

// accountWorker is AccountWorkerSelector with the ref resolved. Params is the author's JSON object, compact; "" is none.
type accountWorker struct {
	Repository, Code, Params string
}

// columns are worker_repository, worker_code and worker_params.
func (w *accountWorker) columns() (repository, code, params *string) {
	if w == nil {
		return nil, nil, nil
	}
	if w.Params != "" {
		params = &w.Params
	}
	return &w.Repository, &w.Code, params
}

func sameWorker(a, b *accountWorker) bool {
	return a == b || a != nil && b != nil && *a == *b
}

type accountInsert struct {
	ID          int64
	Kind        string
	Name        string
	Credentials []byte
	KeyVersion  int64
	KeyHint     string
	Cancel      uint32
	UID         string
	Exchange    string // "" when the registry says it
	Worker      *accountWorker
	At          time.Time
}

// accountCipher is a replacement of the AEAD column. Nil on an update keeps it.
// The sealbox lives on account_replicas and is rewritten there (E21-D048).
type accountCipher struct {
	AEAD    []byte
	Version int64
	Hint    string // of the key in it
}

// accountChange is one update. Plain is set only when credentials change, so that the transaction can seal every replica
// again (E21-D047), and Pubs is then the public key of each TD instance that has one.
type accountChange struct {
	Name   string
	Cancel uint32
	Creds  *accountCipher
	Plain  *apiv1.Credentials
	Pubs   map[string]sealbox.PublicKey
	Worker *accountWorker // what it is to be, changed or not
	At     time.Time
}

func (s *Server) decorate(row *accountPublic) {
	if k, ok := s.kindByName(row.Kind); ok {
		row.Exchange = k.Exchange
	}
}

func settingsJSON(cancel uint32) ([]byte, error) {
	return json.Marshal(struct {
		Cancel uint32 `json:"cancel_on_disconnect_s"`
	}{Cancel: cancel})
}

func cancelOf(b []byte) (uint32, error) {
	var doc struct {
		Cancel uint32 `json:"cancel_on_disconnect_s"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return 0, errUnreadable
	}
	return doc.Cancel, nil
}

// scanAccount reads accountCols, and then what the query selects after them.
func scanAccount(row pgx.Row, more ...any) (accountPublic, error) {
	var (
		p        accountPublic
		w        accountWorker
		settings []byte
	)
	err := row.Scan(append([]any{
		&p.ID, &p.Kind, &p.Name, &settings, &p.Enabled, &p.UID,
		&p.Created, &p.Updated, &p.Deleted, &p.Revision, &p.Exchange,
		&w.Repository, &w.Code, &w.Params,
		&p.KeyHint, &p.KeySet,
	}, more...)...)
	if err != nil {
		return accountPublic{}, err
	}
	if w.Code != "" {
		p.Worker = &w
	}
	cancel, err := cancelOf(settings)
	if err != nil {
		return accountPublic{}, err
	}
	p.Cancel = cancel
	return p, nil
}

// sealAEAD encrypts cred for Postgres (E21-D003, E21-D019). The plaintext is cleared
// before return. The blob is not logged. The sealbox is written later, per replica.
func (s *Server) sealAEAD(apiID int64, kind string, cred *apiv1.Credentials) (ct []byte, ver int64, err error) {
	if cred == nil {
		return nil, 0, errors.New("api: credentials are required")
	}
	box := requestCredentials(cred)
	plain, err := proto.Marshal(&statev1.AccountCredentials{
		ApiId: apiID, Kind: kind, KeyType: box.KeyType,
		Key: box.Key, Secret: box.Secret, Passphrase: box.Passphrase,
	})
	if err != nil {
		return nil, 0, err
	}
	defer clear(plain)
	ct, err = s.cfg.AccountKeys.Seal(apiID, kind, plain)
	if err != nil {
		return nil, 0, err
	}
	header, err := accountkey.HeaderVersion(ct)
	if err != nil {
		clear(ct)
		return nil, 0, err
	}
	if len(ct) < accountkey.MinCiphertext {
		clear(ct)
		return nil, 0, errUnreadable
	}
	return ct, int64(header), nil
}

func (s *Server) liveNameTaken(ctx context.Context, name string, except int64) (bool, error) {
	pool, err := s.db()
	if err != nil {
		return false, err
	}
	var taken bool
	err = pool.QueryRow(ctx, `
SELECT EXISTS (
    SELECT 1 FROM accounts
    WHERE name = $1 AND deleted_at IS NULL AND api_id <> $2
)`, name, except).Scan(&taken)
	if err != nil {
		return false, storageErr(err)
	}
	return taken, nil
}

func (s *Server) insertAccount(ctx context.Context, in accountInsert) (accountPublic, error) {
	pool, err := s.db()
	if err != nil {
		return accountPublic{}, err
	}
	settings, err := settingsJSON(in.Cancel)
	if err != nil {
		return accountPublic{}, err
	}
	repository, code, params := in.Worker.columns()
	var rev int64
	var created, updated time.Time
	err = pool.QueryRow(ctx, `
INSERT INTO accounts (
    api_id, kind, name, credentials, key_version, settings, enabled,
    exch_account_uid, created_at, updated_at, revision,
    exchange, worker_repository, worker_code, worker_params,
    api_key_hint, credentials_changed_at
) VALUES (
    $1, $2, $3, $4, $5, $6, true,
    $7, $8, $8, 1,
    nullif($9, ''), $10, $11, $12,
    $13, $8
)
RETURNING revision, created_at, updated_at`,
		in.ID, in.Kind, in.Name, in.Credentials, in.KeyVersion, settings,
		in.UID, in.At, in.Exchange, repository, code, params, in.KeyHint,
	).Scan(&rev, &created, &updated)
	if err != nil {
		if name, ok := pgConstraint(err); ok {
			switch name {
			case "accounts_pkey":
				clear(in.Credentials)
				return accountPublic{}, errConflict
			case "accounts_name_live":
				clear(in.Credentials)
				return accountPublic{}, errNameTaken
			}
		}
		clear(in.Credentials)
		return accountPublic{}, storageErr(err)
	}
	return accountPublic{
		ID: in.ID, Kind: in.Kind, Name: in.Name, Cancel: in.Cancel, Enabled: true,
		UID: in.UID, Created: created, Updated: updated, Revision: rev,
		Exchange: in.Exchange, Worker: in.Worker,
		KeyHint: in.KeyHint, KeySet: &created,
	}, nil
}

func (s *Server) getAccount(ctx context.Context, id int64) (accountPublic, error) {
	pool, err := s.db()
	if err != nil {
		return accountPublic{}, err
	}
	row, err := scanAccount(pool.QueryRow(ctx, `SELECT `+accountCols+` FROM accounts a WHERE a.api_id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return accountPublic{}, errNotFound
	}
	if err != nil {
		if errors.Is(err, errUnreadable) {
			return accountPublic{}, err
		}
		return accountPublic{}, storageErr(err)
	}
	s.decorate(&row)
	return row, nil
}

func (s *Server) listAccounts(ctx context.Context, include bool, after int64, limit int) ([]accountPublic, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `
SELECT `+accountCols+`
FROM accounts a
WHERE ($1::bool OR deleted_at IS NULL)
  AND ($2::bigint = 0 OR api_id > $2)
ORDER BY api_id
LIMIT $3`, include, after, limit)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	var out []accountPublic
	for rows.Next() {
		row, err := scanAccount(rows)
		if err != nil {
			if errors.Is(err, errUnreadable) {
				return nil, err
			}
			return nil, storageErr(err)
		}
		s.decorate(&row)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	return out, nil
}

// lockAccount locks the row of a live account that is still at rev.
func lockAccount(ctx context.Context, tx pgx.Tx, id, rev int64) (accountPublic, error) {
	cur, err := scanAccount(tx.QueryRow(ctx, `SELECT `+accountCols+` FROM accounts a WHERE a.api_id = $1 FOR UPDATE`, id))
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return accountPublic{}, errNotFound
	case errors.Is(err, errUnreadable):
		return accountPublic{}, err
	case err != nil:
		return accountPublic{}, storageErr(err)
	case cur.Deleted != nil:
		return accountPublic{}, errNotFound
	case cur.Revision != rev:
		return accountPublic{}, errConflict
	}
	return cur, nil
}

// updateAccount applies next to an account that is still at rev, with the key of each of its replicas (E21-D022,
// E25-D017). An account that is already what next says keeps its revision, and nothing is written (E10-D034, E21-D027).
func (s *Server) updateAccount(ctx context.Context, id, rev int64, next accountChange) (accountPublic, error) {
	var out accountPublic
	err := s.inTx(ctx, func(tx pgx.Tx, w txner) error {
		cur, err := lockAccount(ctx, tx, id, rev)
		if err != nil {
			return err
		}
		out = cur
		if cur.Name == next.Name && cur.Cancel == next.Cancel && cur.Enabled && next.Creds == nil && sameWorker(cur.Worker, next.Worker) {
			return nil
		}
		reps, err := lockReplicas(ctx, tx, id)
		if err != nil {
			return err
		}
		if next.Plain != nil {
			if err := resealReplicas(ctx, tx, cur, reps, next); err != nil {
				return err
			}
		}
		if out, err = writeAccount(ctx, tx, cur, next); err != nil {
			return err
		}
		ops := make([]kv.Op, 0, len(reps))
		for _, rep := range reps {
			val, err := projectionBytes(out, rep.Sealed)
			if err != nil {
				return err
			}
			ops = append(ops, kv.OpPut(state.AccountKey(rep.Inst, id), string(val)))
		}
		if len(ops) == 0 {
			return nil
		}
		_, err = txn(ctx, w, nil, ops, nil)
		return err
	})
	return out, err
}

// resealReplicas seals the new credentials for every replica, in reps too.
func resealReplicas(ctx context.Context, tx pgx.Tx, acct accountPublic, reps []replicaRow, next accountChange) error {
	box := requestCredentials(next.Plain)
	for i := range reps {
		rep := &reps[i]
		pub, ok := next.Pubs[rep.Inst]
		if !ok { // placed there since the caller looked
			return errConflict
		}
		sealed, err := sealbox.SealCredentials(pub, acct.ID, acct.Kind, box)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE account_replicas
SET sealed_credentials = $1, updated_at = $2
WHERE td_instance = $3 AND api_id = $4`, sealed, next.At, rep.Inst, acct.ID); err != nil {
			return storageErr(err)
		}
		rep.Sealed, rep.Updated = sealed, next.At
	}
	return nil
}

// writeAccount writes next over cur, whose row tx has locked.
func writeAccount(ctx context.Context, tx pgx.Tx, cur accountPublic, next accountChange) (accountPublic, error) {
	settings, err := settingsJSON(next.Cancel)
	if err != nil {
		return accountPublic{}, err
	}
	repository, code, params := next.Worker.columns()
	var creds []byte
	var version *int64
	if next.Creds != nil {
		creds, version = next.Creds.AEAD, &next.Creds.Version
		at := next.At.Truncate(time.Microsecond) // as the next read has it
		cur.KeyHint, cur.KeySet = next.Creds.Hint, &at
	}
	err = tx.QueryRow(ctx, `
UPDATE accounts SET
    name = $2, settings = $3, enabled = true, revision = revision + 1, updated_at = $4,
    worker_repository = $5, worker_code = $6, worker_params = $7,
    credentials = COALESCE($8, credentials), key_version = COALESCE($9, key_version),
    api_key_hint = nullif($10, ''), credentials_changed_at = $11
WHERE api_id = $1
RETURNING revision`, cur.ID, next.Name, settings, next.At, repository, code, params, creds, version,
		cur.KeyHint, cur.KeySet).Scan(&cur.Revision)
	if name, ok := pgConstraint(err); ok && name == "accounts_name_live" {
		return accountPublic{}, errNameTaken
	}
	if err != nil {
		return accountPublic{}, storageErr(err)
	}
	cur.Name, cur.Cancel, cur.Worker = next.Name, next.Cancel, next.Worker
	cur.Enabled, cur.Updated = true, next.At
	return cur, nil
}

// deleteAccount marks an account that is still at rev deleted, and removes its replicas with their keys (E21-D012,
// E21-D024, E25-D017).
func (s *Server) deleteAccount(ctx context.Context, id, rev int64) error {
	return s.inTx(ctx, func(tx pgx.Tx, w txner) error {
		if _, err := lockAccount(ctx, tx, id, rev); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
UPDATE accounts SET deleted_at = $2, updated_at = $2, revision = revision + 1 WHERE api_id = $1`, id, s.now().UTC()); err != nil {
			return storageErr(err)
		}
		rows, err := tx.Query(ctx, `DELETE FROM account_replicas WHERE api_id = $1 RETURNING td_instance`, id)
		if err != nil {
			return storageErr(err)
		}
		insts, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(insts) == 0 {
			return storageErr(err)
		}
		ops := make([]kv.Op, len(insts))
		for i, inst := range insts {
			ops[i] = kv.OpDelete(state.AccountKey(inst, id))
		}
		_, err = txn(ctx, w, nil, ops, nil)
		return err
	})
}
