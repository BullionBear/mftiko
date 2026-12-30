package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// replicaRow is one account_replicas row (E21-D048). Sealed is the sealbox for that
// TD instance. It is not a response field and must not be logged.
type replicaRow struct {
	Inst    string
	Sealed  []byte
	Created time.Time
	Updated time.Time
}

// replicaView is an account plus one replica, the unit reconcile looks at.
// replicaCreated is account_replicas.created_at, the clock when no session has ended (E21-D056).
type replicaView struct {
	accountPublic
	Inst           string
	replicaCreated time.Time
	sealed         []byte
}

// rejectTDInstance reports a request that still carries td_instance (E21-D052).
// A present key is rejected even when the value is null or empty. Decode errors
// are left to the caller. The check does not look inside nested strings.
func rejectTDInstance(body []byte) []apiv1.FieldError {
	if len(body) == 0 {
		return nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil
	}
	if _, ok := raw["td_instance"]; ok {
		return []apiv1.FieldError{{Path: "/td_instance", Reason: "is not accepted"}}
	}
	return nil
}

func requestCredentials(cred *apiv1.Credentials) sealbox.Credentials {
	pass := ""
	if cred != nil && cred.Passphrase != nil {
		pass = *cred.Passphrase
	}
	out := sealbox.Credentials{}
	if cred != nil {
		out.KeyType = string(cred.KeyType)
		out.Key = cred.Key
		out.Secret = cred.Secret
		out.Passphrase = pass
	}
	return out
}

// lockReplicas is the replicas of an account whose row tx has locked, locked too.
func lockReplicas(ctx context.Context, tx pgx.Tx, id int64) ([]replicaRow, error) {
	rows, err := tx.Query(ctx, `
SELECT td_instance, sealed_credentials, created_at, updated_at
FROM account_replicas
WHERE api_id = $1
ORDER BY td_instance
FOR UPDATE`, id)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	return collectReplicas(rows)
}

// replicaInstances is the TD instances that have a replica of the account.
func (s *Server) replicaInstances(ctx context.Context, id int64) ([]string, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `SELECT td_instance FROM account_replicas WHERE api_id = $1 ORDER BY td_instance`, id)
	if err != nil {
		return nil, storageErr(err)
	}
	insts, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return insts, storageErr(err)
}

func collectReplicas(rows pgx.Rows) ([]replicaRow, error) {
	var out []replicaRow
	for rows.Next() {
		var row replicaRow
		if err := rows.Scan(&row.Inst, &row.Sealed, &row.Created, &row.Updated); err != nil {
			return nil, storageErr(err)
		}
		row.Sealed = append([]byte(nil), row.Sealed...)
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	return out, nil
}

// replicasReachable is E21-D029 for every replica. No replicas is success:
// an account that has never been placed does not depend on the store.
func (s *Server) replicasReachable(insts []string) error {
	for _, inst := range insts {
		if !s.reachable(inst) {
			return fmt.Errorf("%w: %s", errRegionUnavailable, inst)
		}
	}
	return nil
}

// loadReplicaViews reads every replica, including those of a soft-deleted account (E21-D022).
func (s *Server) loadReplicaViews(ctx context.Context) ([]replicaView, error) {
	pool, err := s.db()
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `
SELECT `+accountCols+`, r.td_instance, r.sealed_credentials, r.created_at
FROM account_replicas r
JOIN accounts a ON a.api_id = r.api_id
ORDER BY r.td_instance, r.api_id`)
	if err != nil {
		return nil, storageErr(err)
	}
	defer rows.Close()
	var out []replicaView
	for rows.Next() {
		var view replicaView
		row, err := scanAccount(rows, &view.Inst, &view.sealed, &view.replicaCreated)
		if errors.Is(err, errUnreadable) {
			return nil, err
		}
		if err != nil {
			return nil, storageErr(err)
		}
		view.accountPublic = row
		view.sealed = append([]byte(nil), view.sealed...)
		s.decorate(&view.accountPublic)
		out = append(out, view)
	}
	if err := rows.Err(); err != nil {
		return nil, storageErr(err)
	}
	return out, nil
}

// accountPlace is one account of a session on the TD instance that trades it, with that instance's public key.
type accountPlace struct {
	inst string
	id   int64
	pub  sealbox.PublicKey
}

// accountPlaces resolves where the accounts of a session go, before anything is written: a TD instance without a public key
// is a pubkeyUnavailable (E21-D051), and one that cannot be reached errRegionUnavailable. They come in the order their
// rows are locked in, so that two sessions with the same accounts do not wait for each other.
func (s *Server) accountPlaces(ctx context.Context, spec *sessionv1.SessionSpec) ([]accountPlace, error) {
	out := make([]accountPlace, 0, len(spec.GetAccounts()))
	for _, a := range spec.GetAccounts() {
		inst := a.GetTdInstance()
		if !s.reachable(inst) {
			return nil, fmt.Errorf("%w: %s", errRegionUnavailable, inst)
		}
		pub, err := s.pubkeyFor(ctx, inst)
		if err != nil {
			return nil, err
		}
		out = append(out, accountPlace{inst: inst, id: a.GetApiId(), pub: pub})
	}
	slices.SortFunc(out, func(a, b accountPlace) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.inst, b.inst))
	})
	return out, nil
}

// placeAccounts makes the replica rows of a session's accounts, and returns the puts of their keys, for the caller to run
// in the txn that ends tx (E21-D005).
//
// A replica whose sealbox already fits the instance's public key is used as it is and its key stays untouched, so that its
// worker is not restarted. Its updated_at becomes now: an expiry that found it unused before this session existed waits for
// the same row and then sees that (E21-D063).
func (s *Server) placeAccounts(ctx context.Context, tx pgx.Tx, places []accountPlace) ([]kv.Op, error) {
	var ops []kv.Op
	now := s.now().UTC()
	for _, p := range places {
		row, cred, err := s.lockAccountCipher(ctx, tx, p.id)
		if err != nil {
			return nil, err
		}
		defer clear(cred)
		var cur []byte
		err = tx.QueryRow(ctx, `
SELECT sealed_credentials FROM account_replicas
WHERE td_instance = $1 AND api_id = $2
FOR UPDATE`, p.inst, p.id).Scan(&cur)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, storageErr(err)
		}
		sealed := cur
		if err != nil || !sealbox.SealedTo(p.pub, cur) {
			if sealed, err = s.sealFromStored(p.pub, p.id, row.Kind, cred); err != nil {
				s.log.Error().Int64("api_id", p.id).Str("td_instance", p.inst).Msg("account was not sealed")
				return nil, err
			}
			val, err := projectionBytes(row, sealed)
			if err != nil {
				return nil, err
			}
			ops = append(ops, kv.OpPut(state.AccountKey(p.inst, p.id), string(val)))
		}
		if _, err := tx.Exec(ctx, `
INSERT INTO account_replicas (td_instance, api_id, sealed_credentials, created_at, updated_at)
VALUES ($1, $2, $3, $4, $4)
ON CONFLICT (td_instance, api_id) DO UPDATE SET sealed_credentials = excluded.sealed_credentials, updated_at = excluded.updated_at`,
			p.inst, p.id, sealed, now); err != nil {
			return nil, storageErr(err)
		}
	}
	return ops, nil
}

func (s *Server) lockAccountCipher(ctx context.Context, tx pgx.Tx, id int64) (accountPublic, []byte, error) {
	var cred []byte
	row, err := scanAccount(tx.QueryRow(ctx, `
SELECT `+accountCols+`, a.credentials
FROM accounts a WHERE a.api_id = $1 FOR UPDATE`, id), &cred)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return accountPublic{}, nil, errNotFound
	case errors.Is(err, errUnreadable):
		clear(cred)
		return accountPublic{}, nil, err
	case err != nil:
		return accountPublic{}, nil, storageErr(err)
	case row.Deleted != nil:
		clear(cred)
		return accountPublic{}, nil, errNotFound
	}
	s.decorate(&row)
	return row, cred, nil
}

func (s *Server) sealFromStored(pub sealbox.PublicKey, id int64, kind string, cred []byte) ([]byte, error) {
	plain, err := s.cfg.AccountKeys.Open(id, kind, cred)
	if err != nil {
		return nil, errUnreadable
	}
	defer clear(plain)
	var msg statev1.AccountCredentials
	if err := proto.Unmarshal(plain, &msg); err != nil {
		return nil, errUnreadable
	}
	sealed, err := sealbox.SealCredentials(pub, id, kind, sealbox.Credentials{
		KeyType: msg.KeyType, Key: msg.Key, Secret: msg.Secret, Passphrase: msg.Passphrase,
	})
	if err != nil {
		return nil, err
	}
	if len(sealed) < minSealedCredentials {
		clear(sealed)
		return nil, errUnreadable
	}
	return sealed, nil
}
