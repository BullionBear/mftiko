package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
)

// as sends a console request of session's: with the cookie and, for a write, the Content-Type it needs.
func (e *signInEnv) as(session, method, path, body string) (int, []byte) {
	e.t.Helper()
	code, _, out := e.do(apiCall{method: method, path: "/api/v1" + path, cookie: session, contentType: "application/json", body: body})
	return code, out
}

func (e *signInEnv) newToken(session, name string) apiv1.AccessTokenCreated {
	e.t.Helper()
	b, _ := json.Marshal(apiv1.AccessTokenCreate{Name: name})
	code, body := e.as(session, http.MethodPost, "/auth/tokens", string(b))
	var made apiv1.AccessTokenCreated
	if code != http.StatusCreated || json.Unmarshal(body, &made) != nil || made.Id < 1 || !strings.HasPrefix(made.Token, "mft_") {
		e.t.Fatalf("create %q: %d %s", name, code, body)
	}
	return made
}

func (e *signInEnv) tokens(session string) apiv1.AccessTokenList {
	e.t.Helper()
	code, body := e.as(session, http.MethodGet, "/auth/tokens", "")
	var list apiv1.AccessTokenList
	if code != http.StatusOK || json.Unmarshal(body, &list) != nil || list.Items == nil {
		e.t.Fatalf("tokens: %d %s", code, body)
	}
	return list
}

// with is what a program gets when it asks who it is.
func (e *signInEnv) with(token string) (int, string) {
	e.t.Helper()
	code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/me", bearer: token})
	var me apiv1.Me
	if code == http.StatusOK && (json.Unmarshal(body, &me) != nil || me.ExpiresAt != nil) {
		e.t.Fatalf("me: %s", body)
	}
	return code, me.Name
}

func TestTokens(t *testing.T) {
	e := newSignInEnv(t, nil)
	session := e.setup()
	if list := e.tokens(session); len(list.Items) != 0 || !slices.Contains(list.ConfigTokens, "ada") {
		t.Fatalf("at first %+v", list)
	}
	for _, name := range []string{"", "  ", strings.Repeat("好", 65), "a\nb"} {
		b, _ := json.Marshal(apiv1.AccessTokenCreate{Name: name})
		if code, body := e.as(session, http.MethodPost, "/auth/tokens", string(b)); code != http.StatusBadRequest || !strings.Contains(string(body), `"/name"`) {
			t.Fatalf("a token called %q: %d %s", name, code, body)
		}
	}
	made := e.newToken(session, " pms ")
	if made.Name != "pms" {
		t.Fatalf("name %q", made.Name)
	}
	if code, body := e.as(session, http.MethodPost, "/auth/tokens", `{"name":"pms"}`); code != http.StatusConflict || !strings.Contains(string(body), `"/name"`) {
		t.Fatalf("the same name: %d %s", code, body)
	}
	bot := e.newToken(session, "bot")

	list := e.tokens(session)
	if len(list.Items) != 2 || list.Items[0].Name != "bot" || list.Items[1].Name != "pms" || list.Items[1].Id != made.Id || list.Items[1].LastUsedAt != nil {
		t.Fatalf("tokens %+v", list.Items)
	}
	// It is its maker, as a bearer only, and it is remembered when it was used.
	if code, name := e.with(made.Token); code != http.StatusOK || name != "Yite" {
		t.Fatalf("the token: %d %q", code, name)
	}
	if code, _ := e.as(made.Token, http.MethodGet, "/auth/me", ""); code != http.StatusUnauthorized {
		t.Fatalf("the token as a cookie: %d", code)
	}
	if code, _ := e.with(made.Token[:len(made.Token)-1] + "!"); code != http.StatusUnauthorized {
		t.Fatalf("not quite the token: %d", code)
	}
	if got := e.tokens(session).Items[1].LastUsedAt; got == nil || !got.Equal(e.clock.Now()) {
		t.Fatalf("last used %v", got)
	}

	// Whoever finds it cannot make another, take the others away, or change the password.
	for _, c := range []apiCall{
		{method: http.MethodGet, path: "/api/v1/auth/tokens"},
		{method: http.MethodPost, path: "/api/v1/auth/tokens", body: `{"name":"mine"}`},
		{method: http.MethodDelete, path: fmt.Sprintf("/api/v1/auth/tokens/%d", bot.Id)},
		{method: http.MethodPut, path: "/api/v1/auth/password", body: `{"current_password":"a","new_password":"b"}`},
		{method: http.MethodGet, path: "/api/v1/auth/identities"},
	} {
		c.bearer = made.Token
		if code, _, body := e.do(c); code != http.StatusNotFound {
			t.Fatalf("%s %s with a token: %d %s", c.method, c.path, code, body)
		}
	}
	// It outlives the sessions, and the password they were signed in with.
	if code, _, _ := e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/logout", bearer: made.Token}); code != http.StatusNoContent {
		t.Fatalf("logout with a token: %d", code)
	}
	if code, body := e.as(session, http.MethodPut, "/auth/password", `{"current_password":"`+testPassword+`","new_password":"another good one"}`); code != http.StatusNoContent {
		t.Fatalf("password: %d %s", code, body)
	}
	e.clock.Set(e.clock.Now().Add(sessionRecheck + time.Second))
	if code, _ := e.with(made.Token); code != http.StatusOK {
		t.Fatalf("after a new password: %d", code)
	}
	// Postgres away: it holds, as a session does.
	e.proxy.Cut()
	e.clock.Set(e.clock.Now().Add(sessionRecheck + time.Second))
	if code, _ := e.with(made.Token); code != http.StatusOK {
		t.Fatalf("without Postgres: %d", code)
	}
	if code, _ := e.with(bot.Token); code != http.StatusServiceUnavailable {
		t.Fatalf("one that was never used, without Postgres: %d", code)
	}
	e.proxy.Restore()

	path := fmt.Sprintf("/auth/tokens/%d", made.Id)
	until(t, 10*time.Second, "revoked", func() error {
		if code, body := e.as(session, http.MethodDelete, path, ""); code != http.StatusNoContent {
			return fmt.Errorf("revoke: %d %s", code, body)
		}
		return nil
	})
	if code, _ := e.with(made.Token); code != http.StatusUnauthorized {
		t.Fatalf("a revoked token: %d", code)
	}
	if code, _ := e.as(session, http.MethodDelete, path, ""); code != http.StatusNotFound {
		t.Fatalf("revoke again: %d", code)
	}
	if code, _ := e.with(bot.Token); code != http.StatusOK {
		t.Fatalf("the other token: %d", code)
	}
	for _, secret := range []string{made.Token, bot.Token} {
		if strings.Contains(e.log.String(), secret) {
			t.Fatal("a token is in the log")
		}
	}
}

func (e *signInEnv) audit(session, query string) apiv1.AuditList {
	e.t.Helper()
	code, body := e.as(session, http.MethodGet, "/audit"+query, "")
	var list apiv1.AuditList
	if code != http.StatusOK || json.Unmarshal(body, &list) != nil || list.Items == nil {
		e.t.Fatalf("audit%s: %d %s", query, code, body)
	}
	return list
}

func auditLine(a apiv1.AuditEntry) string {
	line := fmt.Sprintf("%s/%s", a.User, stringOr((*string)(a.Auth)))
	if a.TokenName != nil {
		line += "/" + *a.TokenName
	}
	line += fmt.Sprintf(" %s %s %d", a.Method, strings.TrimPrefix(a.Path, "/api/v1"), a.Status)
	if a.Detail != nil {
		line += " " + *a.Detail
	}
	return line
}

// TestAudit is E26-D009: what was done, by whom, and with what.
func TestAudit(t *testing.T) {
	e, p := oauthEnv(t)
	p.is(map[string]any{"sub": "g-1", "email": "yite@example.com"})
	session := e.setup()
	made := e.newToken(session, "pms")
	revoke := fmt.Sprintf("/auth/tokens/%d", made.Id)
	bad := func(bearer string) {
		e.do(apiCall{method: http.MethodPost, path: "/api/v1/sessions", bearer: bearer, body: `{"password":"SECRET-BODY","sts_instance":"sts-1"}`})
	}
	bad(made.Token)
	bad(tokenAda)
	bad(session)
	bad("nobody's")
	e.post("login", loginJSON("yite", "SECRET-WRONG"))
	at, cookie := e.leave("google", "?link=true", session)
	e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie)
	at, cookie = e.leave("google", "", "")
	e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie)
	e.back("google", "code=SECRET-CODE&state=", cookie)
	e.with(made.Token) // a read
	e.as(session, http.MethodDelete, revoke, "")

	want := []string{ // newest first
		"Yite/console DELETE " + revoke + " 204 pms",
		"/ GET /auth/oauth/google/callback 302 expired",
		"Yite/ GET /auth/oauth/google/callback 302 signed_in",
		"Yite/ GET /auth/oauth/google/callback 302 linked",
		"/ POST /auth/login 401 wrong username or password",
		"/ POST /sessions 401 invalid bearer token",
		"Yite/cli POST /sessions 400 invalid request",
		"ada/config/ada POST /sessions 400 invalid request",
		"Yite/token/pms POST /sessions 400 invalid request",
		"Yite/console POST /auth/tokens 201",
		"Yite/ POST /auth/setup 204",
	}
	var all apiv1.AuditList
	until(t, 10*time.Second, "audit rows", func() error {
		all = e.audit(session, "")
		var got []string
		for _, a := range all.Items {
			got = append(got, auditLine(a))
		}
		if !slices.Equal(got, want) {
			return errors.New(strings.Join(got, "\n"))
		}
		return nil
	})
	if all.NextCursor != nil {
		t.Fatal("a next page of everything")
	}
	first := all.Items[len(want)-1]
	if !requestIDHeader(first.RequestId) || first.RemoteAddr == "" || first.DurationMs < 0 || first.At.IsZero() {
		t.Fatalf("setup %+v", first)
	}
	login := all.Items[4]
	if login.Body == nil || string(*login.Body) != `{"username":"yite"}` {
		t.Fatalf("login body %v", login.Body)
	}
	raw, _ := json.Marshal(all)
	if strings.Contains(string(raw), "SECRET") || strings.Contains(string(raw), made.Token) {
		t.Fatalf("a secret is in the audit: %s", raw)
	}

	// By page.
	var paged []int64
	for q, pages := "?limit=3", 0; ; pages++ {
		page := e.audit(session, q)
		for _, a := range page.Items {
			paged = append(paged, a.Id)
		}
		if page.NextCursor == nil {
			break
		}
		if len(page.Items) != 3 || pages > 5 {
			t.Fatalf("page %d has %d", pages, len(page.Items))
		}
		q = "?limit=3&cursor=" + url.QueryEscape(*page.NextCursor)
	}
	if len(paged) != len(want) || !slices.IsSortedFunc(paged, func(a, b int64) int { return int(b - a) }) {
		t.Fatalf("pages %v", paged)
	}

	for q, n := range map[string]int{
		"?auth=console": 2, "?auth=cli": 1, "?auth=token": 1, "?auth=config": 1, "?auth=none": 6,
		"?auth=token&token_name=pms": 1, "?auth=config&token_name=pms": 0, "?token_name=ada": 1,
	} {
		if got := e.audit(session, q); len(got.Items) != n {
			t.Errorf("%s: %d entries, want %d", q, len(got.Items), n)
		}
	}
	for _, q := range []string{"?auth=root", "?cursor=!!", "?cursor=bm8", "?limit=0"} {
		if code, body := e.as(session, http.MethodGet, "/audit"+q, ""); code != http.StatusBadRequest {
			t.Errorf("%s: %d %s", q, code, body)
		}
	}
	if code, _, _ := e.do(apiCall{method: http.MethodGet, path: "/api/v1/audit"}); code != http.StatusUnauthorized {
		t.Fatalf("the audit for nobody: %d", code)
	}
	e.proxy.Cut()
	if code, body := e.as(session, http.MethodGet, "/audit", ""); code != http.StatusServiceUnavailable {
		t.Fatalf("the audit without Postgres: %d %s", code, body)
	}
}
