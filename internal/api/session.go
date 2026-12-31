package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	sessionv1 "github.com/BullionBear/mftiko/contract/gen/mftiko/session/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// endAttempts is how many times one end re-reads and CAS-es the spec (E10-D037). E10-D037 says the server
// retries and does not name a count. This is the same bound as one id allocation, not a new limit.
const endAttempts = idAttempts

// CreateSession validates the body and creates the session, or answers with the one its Idempotency-Key already made
// (E10-D031, E10-D068).
func (s *Server) CreateSession(w http.ResponseWriter, r *http.Request, params apiv1.CreateSessionParams) {
	key := ""
	if params.IdempotencyKey != nil {
		key = *params.IdempotencyKey
		if !validIdempotencyKey(key) {
			writeFields(w, []apiv1.FieldError{{Path: "Idempotency-Key", Reason: "must be 1 to 255 visible ASCII characters"}})
			return
		}
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, apiv1.ErrorCodeValidationFailed, "Bad Request", "invalid request", nil)
		return
	}
	req, fields := decodeCreate(body)
	if len(fields) > 0 {
		writeFields(w, fields)
		return
	}
	spec, fields, err := s.buildSessionSpec(r.Context(), req)
	if len(fields) > 0 {
		writeFields(w, fields)
		return
	}
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	raw, err := proto.Marshal(spec)
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	for look := 0; ; look++ {
		if key != "" {
			row, err := s.idempotencyRow(r.Context(), key)
			if err != nil {
				s.writeSessionProblem(w, err)
				return
			}
			if row != nil {
				// The replay is this session, so its own algos are not an overlap (E10-D012, E10-D068).
				cur, err := s.replay(r.Context(), row, raw)
				if err != nil {
					s.writeSessionProblem(w, err)
					return
				}
				s.writeCreated(w, r, row, cur.Value, cur.ModRevision)
				return
			}
		}
		rec, err := s.createSession(r.Context(), req.StsInstance, spec, actorName(r), key)
		if errors.Is(err, errKeyTaken) && look == 0 {
			continue // another request with the key was faster: it made the row that this one looks for again
		}
		if err != nil {
			s.writeSessionProblem(w, err)
			return
		}
		s.writeCreated(w, r, rec, rec.Spec, *rec.CreateRevision)
		return
	}
}

func (s *Server) writeCreated(w http.ResponseWriter, r *http.Request, rec *sessionRecord, spec []byte, rev int64) {
	if st := accessFrom(r.Context()); st != nil {
		st.sessionID = rec.SessionID
	}
	sess, err := s.sessionView(rec.STS, rec.SessionID, spec, rev, rec)
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/sessions/"+rec.SessionID)
	writeJSON(w, http.StatusCreated, sess)
}

func actorName(r *http.Request) string {
	st := accessFrom(r.Context())
	if st == nil || st.actor == nil {
		return ""
	}
	return st.actor.name
}

// createSession allocates a session_id and creates the session under it, in one transaction: its record, the accounts it
// trades on their TD instances, and its spec (E10-D031, E21-D005, E25-D017). One that fails leaves none of them.
//
// The store must be available (E10-D014), or it is errRegionUnavailable before any write: the mirror is what the check of
// the ids and the algos reads. An id is taken while any key names it (state.SessionOf): its spec, and also a status, demand
// or ack left without one, such as a status the STS put back after W5 deleted the spec.
func (s *Server) createSession(ctx context.Context, sts string, spec *sessionv1.SessionSpec, actor, key string) (*sessionRecord, error) {
	if s.cfg.Planes[sts] != state.PlaneSTS {
		return nil, fmt.Errorf("api: %q is not an STS instance", sts)
	}
	raw, err := proto.Marshal(spec)
	if err != nil {
		return nil, err
	}
	view, err := s.availableView()
	if err != nil {
		return nil, err
	}
	if err := algoOverlap(view, spec, ""); err != nil {
		return nil, err
	}
	places, err := s.accountPlaces(ctx, spec)
	if err != nil {
		return nil, err
	}
	rec := &sessionRecord{
		STS: sts, Spec: raw, SHA: digestSpec(raw), State: recCreated, Desired: desRunning,
		CreatedBy: ptrOrNil(actor), IdempotencyKey: ptrOrNil(key), CreatedAt: s.now().UTC(),
	}
	taken := sessionIDs(view)
	src := s.ids()
	_, err = allocate(idAttempts,
		func() (string, error) { return newSessionID(src) },
		func(id string) bool { _, ok := taken[id]; return ok },
		func(id string) error {
			rec.SessionID = id
			return s.inTx(ctx, func(tx pgx.Tx, w txner) error {
				if err := s.insertRecord(ctx, tx, rec); err != nil {
					return err
				}
				ops, err := s.placeAccounts(ctx, tx, places)
				if err != nil {
					return err
				}
				spec := state.SessionSpecKey(sts, id)
				resp, err := txn(ctx, w, []kv.Cmp{kv.Compare(kv.CreateRevision(spec), "=", 0)},
					append(ops, kv.OpPut(spec, string(raw))), nil)
				if err != nil {
					return err
				}
				if !resp.Succeeded {
					return fmt.Errorf("%w: %s exists", errConflict, spec)
				}
				return s.setCreateRevision(ctx, tx, rec, resp.Revision)
			})
		})
	if err != nil {
		return nil, err
	}
	return rec, nil
}

func ptrOrNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// replay is the spec of the session that an Idempotency-Key already made, as it is now (E10-D068). A key that was used for
// something else, or whose session is gone, is 409: create has no 404, and the key must not open a second session.
func (s *Server) replay(ctx context.Context, row *sessionRecord, raw []byte) (*kv.KeyValue, error) {
	if !specContentEqual(row.Spec, raw) || row.State != recCreated || row.CreateRevision == nil {
		return nil, errIdempotencyConflict
	}
	cur, err := s.readKey(ctx, state.SessionSpecKey(row.STS, row.SessionID))
	if err != nil {
		return nil, err
	}
	if cur == nil || cur.CreateRevision != *row.CreateRevision {
		return nil, errIdempotencyConflict
	}
	return cur, nil
}

// EndSession sets desired_state to ended, in the spec and in the record (E10-D031, E13-D003). A session that was asked
// to end already is 200 again. A spec without a record, which the API did not write, is ended too, and logged (E10-D072).
func (s *Server) EndSession(w http.ResponseWriter, r *http.Request, id apiv1.SessionID) {
	ctx := r.Context()
	sts, err := s.homeOf(ctx, string(id))
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	rec, spec, rev, err := s.endSession(ctx, sts, string(id))
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	sess, err := s.sessionView(sts, string(id), spec, rev, rec)
	if err != nil {
		s.writeSessionProblem(w, err)
		return
	}
	writeJSON(w, http.StatusOK, detailFrom(sess, s.freshness(s.read())))
}

// endSession returns the session's record, or nil, and its spec with the spec's revision.
func (s *Server) endSession(ctx context.Context, sts, id string) (rec *sessionRecord, spec []byte, rev int64, err error) {
	key := state.SessionSpecKey(sts, id)
	for range endAttempts {
		cur, err := s.readKey(ctx, key)
		if err != nil {
			return nil, nil, 0, err
		}
		if cur == nil {
			return nil, nil, 0, errNotFound
		}
		var next sessionv1.SessionSpec
		if err := proto.Unmarshal(cur.Value, &next); err != nil {
			return nil, nil, 0, err
		}
		if next.DesiredState == sessionv1.DesiredState_DESIRED_STATE_ENDED {
			rec, err := s.recordOf(ctx, id, cur.CreateRevision)
			return rec, cur.Value, cur.ModRevision, err
		}
		next.DesiredState = sessionv1.DesiredState_DESIRED_STATE_ENDED
		if spec, err = proto.Marshal(&next); err != nil {
			return nil, nil, 0, err
		}
		err = s.inTx(ctx, func(tx pgx.Tx, w txner) error {
			if rec, err = s.endRecord(ctx, tx, id, cur.CreateRevision, spec); err != nil {
				return err
			}
			rev, err = casPut(ctx, w, key, spec, cur.ModRevision)
			return err
		})
		if errors.Is(err, errConflict) {
			continue
		}
		if err == nil && rec == nil {
			s.noteMissing(id, sts, "session was ended without a record")
		}
		return rec, spec, rev, err
	}
	return nil, nil, 0, fmt.Errorf("%w: %s kept changing", errConflict, key)
}

// homeOf is the STS instance a session is on: its record says it as soon as it exists, and the mirror may be a moment
// behind. A session without a record is looked for in the mirror.
func (s *Server) homeOf(ctx context.Context, id string) (string, error) {
	rows, err := s.recordsWhere(ctx, `session_id = $1 AND state = 'created'`, id)
	if err == nil && len(rows) == 1 { // session_records_open_session_id
		return rows[0].STS, nil
	}
	if err != nil && s.available() {
		return "", err
	}
	return s.findSpec(id)
}

func (s *Server) findSpec(id string) (string, error) {
	rd := s.read()
	if !rd.ok {
		return "", fmt.Errorf("%w: session %s", errRegionUnavailable, id)
	}
	var hits []string
	for key := range rd.view.Entries {
		plane, inst, err := state.Owner(key)
		if err != nil || plane != state.PlaneSTS || key != state.SessionSpecKey(inst, id) {
			continue
		}
		hits = append(hits, inst)
	}
	switch len(hits) {
	case 1:
		return hits[0], nil
	case 0:
		return "", errNotFound
	default:
		return "", fmt.Errorf("api: session %s is in more than one STS instance", id)
	}
}

func (s *Server) writeSessionProblem(w http.ResponseWriter, err error) {
	var unavailable *pubkeyUnavailable
	switch {
	case errors.As(err, &unavailable):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeTdPubkeyUnavailable, http.StatusText(http.StatusConflict), unavailable.Error(), nil)
	case errors.Is(err, errStorage):
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeStorageUnavailable, "Storage Unavailable", "storage is unavailable", nil)
	case errors.Is(err, errRegistryUnconfigured):
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeRegistryUnavailable, "Registry Unavailable", "registry is not configured", nil)
	case errors.Is(err, errRegistry):
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeRegistryUnavailable, "Registry Unavailable", "registry is unavailable", nil)
	case errors.Is(err, errRegionUnavailable):
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeRegionUnavailable, "Region Unavailable", "region is unavailable", nil)
	case errors.Is(err, errNotFound):
		writeProblem(w, http.StatusNotFound, apiv1.ErrorCodeNotFound, "Not Found", "not found", nil)
	case errors.Is(err, errNotTerminal):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeNotTerminal, "Conflict", "session is not terminal", nil)
	case errors.Is(err, errNoRecord):
		writeProblem(w, http.StatusInternalServerError, apiv1.ErrorCodeInternal, "Internal Server Error", "internal error", nil)
	case errors.Is(err, errAlgoOverlap):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeAlgoOverlap, "Conflict", "algo_id overlaps another session", nil)
	case errors.Is(err, errIdempotencyConflict), errors.Is(err, errKeyTaken), errors.Is(err, errConflict):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeConflict, "Conflict", "the request conflicts with existing state", nil)
	default:
		s.log.Error().Err(err).Msg("session")
		writeProblem(w, http.StatusInternalServerError, apiv1.ErrorCodeInternal, "Internal Server Error", "internal error", nil)
	}
}
