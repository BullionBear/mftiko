package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/api/users"
)

// The audit, for people (E26-D009): what was done, by whom and with what. Reads are in the table and not in this list. The
// first condition is that of the index audit_operations (migration 0017), and has to stay the same: a sign-in with OAuth is
// a GET.
const auditListSQL = `
SELECT id, at_ns, user_name, auth, token_name, method, path, status, duration_ns, request_id, remote_addr,
       session_id, api_id, body::text, body_truncated, detail
FROM audit
WHERE (method NOT IN ('GET', 'HEAD') OR path LIKE '/api/v1/auth/oauth/%/callback')
  AND ($1 = 0 OR id < $1) AND ($2::text IS NULL OR auth = $2) AND ($3::text IS NULL OR token_name = $3)
ORDER BY id DESC LIMIT $4`

// auditNone asks for the requests that were not authenticated.
const auditNone = "none"

// ListAudit is newest first. The cursor is the id of the last row, so rows that arrive meanwhile change no page.
func (s *Server) ListAudit(w http.ResponseWriter, r *http.Request, params apiv1.ListAuditParams) {
	limit, after, fields := bindPage(params.Limit, params.Cursor)
	var before int64
	if after != "" {
		n, err := strconv.ParseInt(after, 10, 64)
		if err != nil || n < 1 {
			fields = append(fields, apiv1.FieldError{Path: "/cursor", Reason: "is not a cursor from this API"})
		}
		before = n
	}
	var auth *string
	if params.Auth != nil {
		a := string(*params.Auth)
		switch {
		case !params.Auth.Valid():
			fields = append(fields, apiv1.FieldError{Path: "/auth", Reason: "must be console, cli, token, config or none"})
		case a == auditNone:
			a = ""
		}
		auth = &a
	}
	if len(fields) > 0 {
		writeFields(w, fields)
		return
	}
	out := apiv1.AuditList{Items: []apiv1.AuditEntry{}}
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
		rows, err := db.Query(ctx, auditListSQL, before, auth, params.TokenName, limit+1)
		if err != nil {
			return err
		}
		out.Items, err = pgx.AppendRows(out.Items, rows, scanAuditEntry)
		return err
	})
	if err != nil {
		s.log.Warn().Err(err).Msg("audit read")
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeStorageUnavailable, http.StatusText(http.StatusServiceUnavailable), "the audit is unavailable", nil)
		return
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		next := base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(out.Items[limit-1].Id, 10)))
		out.NextCursor = &next
	}
	writeJSON(w, http.StatusOK, out)
}

func scanAuditEntry(row pgx.CollectableRow) (apiv1.AuditEntry, error) {
	var (
		e                       apiv1.AuditEntry
		atNS, durationNS        int64
		auth, tokenName, detail string
		body                    *string
	)
	err := row.Scan(&e.Id, &atNS, &e.User, &auth, &tokenName, &e.Method, &e.Path, &e.Status, &durationNS, &e.RequestId, &e.RemoteAddr,
		&e.SessionId, &e.ApiId, &body, &e.BodyTruncated, &detail)
	if err != nil {
		return e, err
	}
	e.At = time.Unix(0, atNS).UTC()
	e.DurationMs = float64(durationNS) / 1e6
	if auth != "" {
		a := apiv1.AuditEntryAuth(auth)
		e.Auth = &a
	}
	e.TokenName, e.Detail = ptrOrNil(tokenName), ptrOrNil(detail)
	if body != nil {
		raw := json.RawMessage(*body)
		e.Body = &raw
	}
	return e, nil
}
