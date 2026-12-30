package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// retain is W5 (E10-D017, E10-D031, E10-D080–E10-D083): the sessions that ended longer than the retention ago are closed.
// It is a step of reconcileOnce, so it has no loop of its own (E10-D083). It reads the mirror; what changed since is found
// by closeSession, and left for a later pass.
func (s *Server) retain(ctx context.Context) {
	cutoff := s.now().Add(-s.retention())
	for _, item := range s.retentionItems() {
		if !item.phaseKnown || !pastRetention(item.updated, item.terminal, cutoff) {
			continue
		}
		err := s.closeSession(ctx, &item)
		switch {
		case err == nil:
		case errors.Is(err, errConflict):
			s.log.Info().Str("session_id", item.id).Msg("session changed before it was closed")
		case s.quiet(err):
			return
		case errors.Is(err, errNoRecord):
		case errors.Is(err, errStorage), errors.Is(err, errRegionUnavailable):
			s.logDB(err, item.id, item.sts, "retention")
			return // the others would fail too
		default:
			s.logDB(err, item.id, item.sts, "retention")
		}
	}
}

// closeSession deletes a session's keys and closes its record, which keeps the last status, in one transaction (W5). A key
// that changed since item was read is errConflict, and a session without a record is errNoRecord and logged: neither is
// deleted then. Without a spec, item is the status the STS wrote after the spec was deleted (E10-D082).
func (s *Server) closeSession(ctx context.Context, item *retainItem) error {
	spec, status := state.SessionSpecKey(item.sts, item.id), state.SessionStatusKey(item.sts, item.id)
	cmps := []kv.Cmp{
		kv.Compare(kv.ModRevision(spec), "=", item.spec.ModRevision), // 0 when there is none
		kv.Compare(kv.ModRevision(status), "=", item.status.ModRevision),
	}
	err := s.inTx(ctx, func(tx pgx.Tx, w txner) error {
		if err := s.closeRecord(ctx, tx, item); err != nil {
			return err
		}
		resp, err := txn(ctx, w, cmps, []kv.Op{kv.OpDelete(spec), kv.OpDelete(status)}, nil)
		if err == nil && !resp.Succeeded {
			err = fmt.Errorf("%w: session %s changed since it was read", errConflict, item.id)
		}
		return err
	})
	if errors.Is(err, errNoRecord) {
		s.noteMissing(item.id, item.sts, "terminal session has no record; not deleted")
	}
	return err
}

func (s *Server) retention() time.Duration {
	if s.cfg.Retention > 0 {
		return s.cfg.Retention
	}
	return DefaultRetention
}

// retainItem is one session in one STS instance, as it was read: its spec, its status, or both.
type retainItem struct {
	sts     string
	id      string
	hasSpec bool
	spec    state.Entry
	status  state.Entry

	phaseKnown bool // the status is there and could be read
	terminal   bool
	reason     string
	digest     string
	updated    int64
	final      []byte // the status proto bytes, for the closed row (E10-D117)
}

func (it *retainItem) setSpec(e state.Entry) { it.hasSpec, it.spec = true, e }

func (it *retainItem) setStatus(e state.Entry) error {
	it.status = e
	st := &statev1.SessionStatus{}
	if err := proto.Unmarshal(e.Value, st); err != nil {
		return err
	}
	it.phaseKnown = true
	it.terminal = sessionTerminal(st)
	it.reason = st.GetReason()
	it.digest = st.GetStateOut().GetDigest()
	it.updated = st.GetUpdatedAtNs()
	it.final = e.Value
	return nil
}

func (s *Server) retentionItems() []retainItem {
	type slot struct{ sts, id string }
	index := map[slot]int{}
	var out []retainItem
	view := s.read().view
	for key, entry := range view.Entries {
		plane, inst, err := state.Owner(key)
		if err != nil || plane != state.PlaneSTS {
			continue
		}
		id, ok := state.SessionOf(key)
		if !ok || id == "" {
			continue
		}
		isSpec := key == state.SessionSpecKey(inst, id)
		if !isSpec && key != state.SessionStatusKey(inst, id) {
			continue
		}
		at := slot{inst, id}
		i, seen := index[at]
		if !seen {
			i = len(out)
			index[at] = i
			out = append(out, retainItem{sts: inst, id: id})
		}
		if isSpec {
			out[i].setSpec(entry)
		} else if err := out[i].setStatus(entry); err != nil {
			s.log.Error().Str("session_id", id).Str("sts_instance", inst).Msg("session status decode failed")
		}
	}
	return out
}

// pastRetention is true when the status is DONE or FAILED and its updated_at_ns is
// strictly older than the retention window (E10-D017). A missing timestamp has not
// started the clock: STS writes updated_at_ns whenever it writes a status.
func pastRetention(updated int64, terminal bool, cutoff time.Time) bool {
	if !terminal || updated <= 0 {
		return false
	}
	return time.Unix(0, updated).Before(cutoff)
}

// DeleteSession removes one terminal session now (E10-D017, E10-D084). A session that is
// already gone, including a repeated DELETE, is 204. A live session is 409 not_terminal.
func (s *Server) DeleteSession(w http.ResponseWriter, r *http.Request, sessionID apiv1.SessionID) {
	if err := s.deleteSession(r.Context(), string(sessionID)); err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) deleteSession(ctx context.Context, id string) error {
	rows, err := s.recordsForSessionAll(ctx, id)
	if err != nil {
		return err
	}
	instances, err := s.locateSession(id)
	if err != nil {
		return err
	}
	if len(instances) == 0 {
		if hasClosedRecord(rows) {
			return nil
		}
		if len(rows) > 0 {
			return errNotTerminal
		}
		return errNotFound
	}
	for _, sts := range instances {
		if err := s.deleteOnSTS(ctx, id, sts); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) deleteOnSTS(ctx context.Context, id, sts string) error {
	for range endAttempts {
		item := &retainItem{sts: sts, id: id}
		spec, err := s.readKey(ctx, state.SessionSpecKey(sts, id))
		if err != nil {
			return err
		}
		status, err := s.readKey(ctx, state.SessionStatusKey(sts, id))
		if err != nil {
			return err
		}
		if spec == nil && status == nil {
			return nil
		}
		if spec != nil {
			item.setSpec(state.Entry{Value: spec.Value, CreateRevision: spec.CreateRevision, ModRevision: spec.ModRevision})
		}
		if status != nil {
			if err := item.setStatus(state.Entry{Value: status.Value, CreateRevision: status.CreateRevision, ModRevision: status.ModRevision}); err != nil {
				return err
			}
		}
		if !item.terminal {
			return errNotTerminal
		}
		if err := s.closeSession(ctx, item); !errors.Is(err, errConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: %s kept changing", errConflict, id)
}

func (s *Server) locateSession(id string) ([]string, error) {
	rd := s.read()
	if !rd.ok {
		return nil, fmt.Errorf("%w: session %s", errRegionUnavailable, id)
	}
	var out []string
	seen := map[string]struct{}{}
	for key := range rd.view.Entries {
		plane, inst, err := state.Owner(key)
		if err != nil || plane != state.PlaneSTS {
			continue
		}
		sid, ok := state.SessionOf(key)
		if !ok || sid != id {
			continue
		}
		if key != state.SessionSpecKey(inst, id) && key != state.SessionStatusKey(inst, id) {
			continue
		}
		if _, ok := seen[inst]; ok {
			continue
		}
		seen[inst] = struct{}{}
		out = append(out, inst)
	}
	return out, nil
}

func hasClosedRecord(rows []sessionRecord) bool {
	for i := range rows {
		if rows[i].State == recClosed {
			return true
		}
	}
	return false
}
