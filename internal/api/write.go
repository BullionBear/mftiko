package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// The writes of PROTOCOL §3.2 W10 (E10-D006, E10-D042, E25-D017). Each is one transaction (inTx) that changes the API's own
// rows and the store's keys together, guarded by row locks and by the txn's compares; nothing takes an election, so any
// number of replicas may run them at once. A failure is one of:
//
//   - errConflict: the compares did not hold. Nothing was written; the caller reads again (409 conflict).
//   - errRegionUnavailable, errStorage: Postgres could not be reached or did not answer in time, at a key or at a row (503).
//     When it was the commit that got no answer, the write may have been applied.
//   - anything else: a bug or a misconfiguration (500 internal), such as a key outside the API's scope.
var (
	errConflict          = errors.New("api: conditions did not hold")
	errRegionUnavailable = errors.New("api: store unavailable")
	errNotFound          = errors.New("api: not found")
	// errIDsExhausted is an allocation whose every candidate was taken (E10-D007, E10-D008). At the expected sizes it does
	// not happen by chance; it means the id source or the keyspace is wrong.
	errIDsExhausted = errors.New("api: no free id")
)

// txner is the write path the primitives run on: state.APIWriter.
type txner interface {
	Txn(ctx context.Context, cmps []kv.Cmp, then, els []kv.Op) (*kv.TxnResponse, error)
}

// inTx runs f in one transaction and commits it: what f changed in the tables, through tx, and in the store, through w, is
// there together or not at all (E25-D017).
//
// f changes its rows first. From w's first txn on every other writer of the store waits for the commit, so after it f may
// only touch rows it has already locked, and must not use another connection: that also keeps two of these from waiting
// for each other. The rows are locked in the order session_records, accounts, account_replicas.
func (s *Server) inTx(ctx context.Context, f func(tx pgx.Tx, w txner) error) error {
	pool, err := s.db()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, kv.CallTimeout)
	defer cancel()
	tx, err := pool.Begin(ctx)
	if err != nil {
		return storageErr(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := f(tx, s.st.APIWriter().In(tx)); err != nil {
		return err
	}
	if err := s.fireHook("commit"); err != nil {
		return err
	}
	return storageErr(tx.Commit(ctx))
}

func (s *Server) fireHook(step string) error {
	if f := s.hook.Load(); f != nil {
		return (*f)(step)
	}
	return nil
}

// txn runs one txn and sorts a failure into errRegionUnavailable or the error as is. A txn whose compares failed is not
// an error here; the primitives decide what that means. The store bounds each call by kv.CallTimeout; the caller's
// deadline, when shorter, ends it too, and either is region_unavailable (E10-D042).
func txn(ctx context.Context, w txner, cmps []kv.Cmp, then, els []kv.Op) (*kv.TxnResponse, error) {
	resp, err := w.Txn(ctx, cmps, then, els)
	if err != nil {
		return nil, classify(err)
	}
	return resp, nil
}

// classify wraps an error of the store in errRegionUnavailable when it says the store was not reached or did not
// answer in time, or was already closed by shutdown. Other errors are returned as they are.
func classify(err error) error {
	if err == nil || !(kv.Unavailable(err) || errors.Is(err, state.ErrStoreClosed)) {
		return err
	}
	return fmt.Errorf("%w: %w", errRegionUnavailable, err)
}

// casPut puts key = val if its mod_revision is still rev, and returns the new mod_revision. errConflict if the key
// changed or is gone.
func casPut(ctx context.Context, w txner, key string, val []byte, rev int64) (int64, error) {
	if rev <= 0 {
		return 0, fmt.Errorf("%w: %s: revision %d", errConflict, key, rev)
	}
	resp, err := txn(ctx, w,
		[]kv.Cmp{kv.Compare(kv.ModRevision(key), "=", rev)},
		[]kv.Op{kv.OpPut(key, string(val))}, nil)
	if err != nil {
		return 0, err
	}
	if !resp.Succeeded {
		return 0, fmt.Errorf("%w: %s is no longer at revision %d", errConflict, key, rev)
	}
	return resp.Revision, nil
}

// readKey is key as the store has it now, not as the mirror last saw it; nil if there is none.
func (s *Server) readKey(ctx context.Context, key string) (*kv.KeyValue, error) {
	resp, err := s.st.Reader().Get(ctx, key)
	if err != nil {
		return nil, classify(err)
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	return resp.Kvs[0], nil
}

// problemOf is the HTTP status and the ErrorCode of the contract (E10-D036) for an error of the write path.
func problemOf(err error) (int, string) {
	switch {
	case errors.Is(err, errConflict):
		return http.StatusConflict, "conflict"
	case errors.Is(err, errRegionUnavailable):
		return http.StatusServiceUnavailable, "region_unavailable"
	case errors.Is(err, errNotFound):
		return http.StatusNotFound, "not_found"
	default:
		return http.StatusInternalServerError, "internal"
	}
}
