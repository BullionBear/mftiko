package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
)

func TestKeyHint(t *testing.T) {
	for key, want := range map[string]string{
		strings.Repeat("a", 30) + "zzzz": "aaaa…zzzz",
		"abcd0123efgh4567":               "abcd…4567",
		"abcd0123efgh":                   "abc…fgh",
		"abcd0123":                       "ab…23",
		"abcd":                           "a…d",
		"abc":                            "…",
		"":                               "…",
		"名名名名" + strings.Repeat("a", 9) + "尾尾尾": "名名名名…a尾尾尾",
		strings.Repeat("a", 20) + "bcd\n":       "aaaa…bcd�",
		"\x00" + strings.Repeat("a", 20):        "�aaa…aaaa", // Postgres keeps no NUL in text
	} {
		if got := keyHint(key); got != want || !utf8.ValidString(got) {
			t.Errorf("%q: %q, want %q", key, got, want)
		}
	}
}

func TestAccountKeyHint(t *testing.T) {
	const (
		firstKey, first   = "Fst1" + "-the-middle-of-it-" + "1tsF", "Fst1…1tsF"
		secondKey, second = "Snd2" + "-the-middle-of-it-" + "2dnS", "Snd2…2dnS"
	)
	env := newWriteEnv(t)
	seedSessionAccount(t, env.server.DSN(), 42) // from before the API had hints, and its key is one character
	f := startAccountFix(t, env)
	conn := env.server.Conn(t)
	check := func(what string, id int64, hint string, changed *time.Time) {
		t.Helper()
		code, _, body := f.call(t, http.MethodGet, fmt.Sprintf("/api/v1/accounts/%d", id), "")
		var got apiv1.Account
		if code != http.StatusOK || json.Unmarshal(body, &got) != nil {
			t.Fatalf("%s: %d %s", what, code, body)
		}
		same := got.CredentialsChangedAt == changed || got.CredentialsChangedAt != nil && changed != nil && got.CredentialsChangedAt.Equal(*changed)
		if stringOr(got.ApiKeyHint) != hint || !same {
			t.Fatalf("%s: hint %q changed %v, want %q %v", what, stringOr(got.ApiKeyHint), got.CredentialsChangedAt, hint, changed)
		}
		if strings.Contains(string(body), "the-middle-of-it") {
			t.Fatalf("%s: the key is in %s", what, body)
		}
	}
	// write is a create or an update: the account it answers, and what the audit says of it.
	write := func(method, path, body string, want int) (apiv1.Account, auditRec) {
		t.Helper()
		code, hdr, out := f.call(t, method, path, body)
		var got apiv1.Account
		if code != want || json.Unmarshal(out, &got) != nil {
			t.Fatalf("%s %s: %d %s", method, path, code, out)
		}
		row := waitAuditID(t, conn, hdr.Get(headerRequestID))
		if row.Body == nil || strings.Contains(*row.Body, "credentials") || strings.Contains(*row.Body+row.Detail, "the-middle-of-it") {
			t.Fatalf("audit %+v", row)
		}
		return got, row
	}
	until(t, 10*time.Second, "the hint of an old account", func() error {
		var hint *string
		if err := conn.QueryRow(t.Context(), `SELECT api_key_hint FROM accounts WHERE api_id = 42`).Scan(&hint); err != nil || hint == nil {
			return errors.Join(errors.New("none"), err)
		}
		return nil
	})
	check("an old account", 42, "…", nil)

	before := time.Now().Add(-time.Microsecond)
	acct, row := write(http.MethodPost, "/api/v1/accounts", accountBody("desk", "Binance", "", "hmac", firstKey, "SECRET", "", nil), http.StatusCreated)
	made := acct.CredentialsChangedAt
	if stringOr(acct.ApiKeyHint) != first || made == nil || made.Before(before) || row.Detail != first {
		t.Fatalf("created %+v, audit %q", acct, row.Detail)
	}
	path := fmt.Sprintf("/api/v1/accounts/%d", acct.ApiId)
	check("created", acct.ApiId, first, made)

	acct, row = write(http.MethodPut, path, fmt.Sprintf(`{"revision":%d,"name":"desk-2"}`, acct.Revision), http.StatusOK)
	if stringOr(acct.ApiKeyHint) != first || row.Detail != "" {
		t.Fatalf("renamed %+v, audit %q", acct, row.Detail)
	}
	check("renamed", acct.ApiId, first, made)

	replace := func(rev int64) string {
		return fmt.Sprintf(`{"revision":%d,"credentials":{"key_type":"hmac","key":"%s","secret":"SECRET-2"}}`, rev, secondKey)
	}
	if _, row = write(http.MethodPut, path, replace(acct.Revision+1), http.StatusConflict); row.Detail != "revision conflict" {
		t.Fatalf("audit of a conflict %q", row.Detail)
	}
	check("not replaced", acct.ApiId, first, made)
	acct, row = write(http.MethodPut, path, replace(acct.Revision), http.StatusOK)
	changed := acct.CredentialsChangedAt
	if stringOr(acct.ApiKeyHint) != second || changed == nil || !changed.After(*made) || row.Detail != second {
		t.Fatalf("replaced %+v, audit %q", acct, row.Detail)
	}
	check("replaced", acct.ApiId, second, changed)

	// What starting does, to an account of before, to one whose key an older version replaced, and to one that will not open.
	fill := func(sql string) {
		t.Helper()
		if _, err := conn.Exec(t.Context(), sql, acct.ApiId); err != nil {
			t.Fatal(err)
		}
		if err := f.srv.fillKeyHints(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	fill(`UPDATE accounts SET api_key_hint = NULL WHERE api_id = $1`)
	check("no hint", acct.ApiId, second, changed)
	fill(`UPDATE accounts SET api_key_hint = 'Fst1…1tsF' WHERE api_id = $1`)
	check("the hint of another key", acct.ApiId, second, nil)
	fill(`UPDATE accounts SET api_key_hint = NULL, credentials = credentials || '\x00' WHERE api_id = $1`)
	check("unreadable", acct.ApiId, "", nil)
	if log := f.log.String(); strings.Count(log, "account has no key hint") != 1 || strings.Contains(log, "the-middle-of-it") || strings.Contains(log, "Snd2") {
		t.Fatalf("log %s", log)
	}
}
