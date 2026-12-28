package api

import (
	"bytes"
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/sealbox"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// projectionBytes is the value of row's key in the store. sealed is stored as it is, so that the same row always gives the
// same value (E21-D028).
func projectionBytes(row accountPublic, sealed []byte) ([]byte, error) {
	if len(sealed) < minSealedCredentials {
		return nil, errUnreadable
	}
	rec := &statev1.Account{
		Name: row.Name, Kind: row.Kind,
		SealedCredentials: append([]byte(nil), sealed...),
		Settings:          &statev1.AccountSettings{CancelOnDisconnectS: row.Cancel},
		Enabled:           true,
	}
	if w := row.Worker; w != nil {
		rec.Worker = &statev1.AccountWorker{Repository: w.Repository, Code: w.Code, Params: []byte(w.Params)}
	}
	b, err := proto.Marshal(rec)
	if err != nil {
		return nil, errUnreadable
	}
	return b, nil
}

type replicaKey struct {
	inst string
	id   int64
}

// refreshReplicas makes each replica's sealbox fit the public key its TD instance has now (E21-D041), and its key say what
// the rows say. A row and its key are always written together (E25-D017), but what a row should look like in the store also
// follows from the code: a release that writes accounts differently reaches the existing ones here. While the store is
// unavailable nothing is written until a later pass.
func (s *Server) refreshReplicas(ctx context.Context) error {
	// A fingerprint that could not be written when the key was seen is retried here (E21-D038).
	s.recordAdopted(ctx)
	rows, err := s.loadReplicaViews(ctx)
	if err != nil {
		return err
	}
	view := s.read().view
	for i := range rows {
		row := &rows[i]
		if row.Deleted != nil || !s.reachable(row.Inst) {
			continue
		}
		pub, known := s.adopted(row.Inst)
		if !known || sealbox.SealedTo(pub, row.sealed) {
			val, err := projectionBytes(row.accountPublic, row.sealed)
			if err != nil {
				s.log.Error().Int64("api_id", row.ID).Str("td_instance", row.Inst).Msg("account projection is unreadable")
				continue
			}
			if bytes.Equal(view.Entries[state.AccountKey(row.Inst, row.ID)].Value, val) {
				continue
			}
		}
		if err := s.refreshReplica(ctx, row.Inst, row.ID, pub, known); err != nil && !s.quiet(err) {
			s.log.Error().Err(err).Int64("api_id", row.ID).Str("td_instance", row.Inst).Msg("account was not refreshed")
		}
	}
	return nil
}

// refreshReplica does it for one, under the locks of its rows. The account's revision and timestamps stay put. Credentials
// that do not open are logged without the error's text, and the sealbox stays as it is.
func (s *Server) refreshReplica(ctx context.Context, inst string, id int64, pub sealbox.PublicKey, known bool) error {
	return s.inTx(ctx, func(tx pgx.Tx, w txner) error {
		row, cred, err := s.lockAccountCipher(ctx, tx, id)
		if errors.Is(err, errNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		defer clear(cred)
		var sealed []byte
		err = tx.QueryRow(ctx, `
SELECT sealed_credentials FROM account_replicas
WHERE td_instance = $1 AND api_id = $2
FOR UPDATE`, inst, id).Scan(&sealed)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return storageErr(err)
		}
		if known && !sealbox.SealedTo(pub, sealed) {
			next, err := s.sealFromStored(pub, id, row.Kind, cred)
			if errors.Is(err, errUnreadable) {
				s.log.Error().Int64("api_id", id).Str("td_instance", inst).Msg("account was not resealed")
				next = sealed
			} else if err != nil {
				return err
			}
			sealed = next
			if _, err := tx.Exec(ctx, `
UPDATE account_replicas SET sealed_credentials = $3
WHERE td_instance = $1 AND api_id = $2`, inst, id, sealed); err != nil {
				return storageErr(err)
			}
		}
		val, err := projectionBytes(row, sealed)
		if err != nil {
			return err
		}
		key := state.AccountKey(inst, id)
		_, err = txn(ctx, w, []kv.Cmp{kv.Compare(kv.Value(key), "=", string(val))}, nil, []kv.Op{kv.OpPut(key, string(val))})
		return err
	})
}
