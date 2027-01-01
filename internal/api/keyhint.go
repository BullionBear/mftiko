package api

import (
	"context"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	statev1 "github.com/BullionBear/mftiko/contract/gen/mftiko/state/v1"
)

// keyHintLen is how much of a key shows at each end.
const keyHintLen = 4

// keyHint is an API key as people are shown it: enough to tell which one it is, and not enough to use (E21-D088). At least
// half of a short key stays hidden. A character that cannot be printed, such as a newline that was pasted along, shows as �.
func keyHint(key string) string {
	r := []rune(strings.Map(func(c rune) rune {
		if unicode.IsPrint(c) {
			return c
		}
		return unicode.ReplacementChar
	}, key))
	n := min(keyHintLen, len(r)/4)
	return string(r[:n]) + "…" + string(r[len(r)-n:])
}

// runKeyHints gives every account its hint once, when the server starts: one from before migration 0018 has none, and one
// whose credentials an older version replaced, after a rollback, has the hint of the key before.
func (s *Server) runKeyHints() {
	defer s.wg.Done()
	last := ""
	for {
		err := s.fillKeyHints(s.ctx)
		if err == nil || s.quiet(err) {
			return
		}
		if msg := err.Error(); msg != last {
			s.log.Error().Err(err).Msg("account key hints")
			last = msg
		}
		if !s.sleep(reencryptIdle) {
			return
		}
	}
}

func (s *Server) fillKeyHints(ctx context.Context) error {
	pool, err := s.db()
	if err != nil {
		return err
	}
	type account struct {
		ID, Revision int64
		Kind, Hint   string
		Credentials  []byte
	}
	rows, err := pool.Query(ctx, `SELECT api_id, revision, kind, coalesce(api_key_hint, ''), credentials FROM accounts ORDER BY api_id`)
	if err != nil {
		return err
	}
	accounts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[account])
	if err != nil {
		return err
	}
	for _, a := range accounts {
		plain, err := s.cfg.AccountKeys.Open(a.ID, a.Kind, a.Credentials)
		if reason, ok := poisonReason(err); ok {
			s.log.Warn().Int64("api_id", a.ID).Str("reason", reason).Msg("account has no key hint")
			continue
		}
		if err != nil {
			return err
		}
		var cred statev1.AccountCredentials
		err = proto.Unmarshal(plain, &cred)
		clear(plain)
		if err != nil {
			s.log.Warn().Int64("api_id", a.ID).Msg("account has no key hint") // err could quote the credentials
			continue
		}
		hint := keyHint(cred.GetKey())
		if hint == a.Hint {
			continue
		}
		// An update meanwhile has set its own. Re-encryption changes the bytes and not the revision, nor the key. A hint that
		// was there and is wrong is an older version's doing, and it did not record when.
		if _, err := pool.Exec(ctx, `
UPDATE accounts SET
    api_key_hint = $3,
    credentials_changed_at = CASE WHEN api_key_hint IS NULL THEN credentials_changed_at END
WHERE api_id = $1 AND revision = $2`, a.ID, a.Revision, hint); err != nil {
			return err
		}
	}
	return nil
}
