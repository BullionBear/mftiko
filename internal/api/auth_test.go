package api

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

const (
	testPassword = "correct horse battery"
	tokenAda     = "tok-0123456789abcdef0123456789abcdef"
	tokenBea     = "tok-fedcba9876543210fedcba9876543210"
	tokenShort   = "x"
	credSecret   = "cred-SECRET-VALUE-do-not-store"
	rawSecret    = "raw-SECRET-VALUE-do-not-store"
	querySecret  = "query-SECRET-VALUE-do-not-store"
	xffSpoof     = "203.0.113.9"
	deadDSN      = "postgres://mftiko@127.0.0.1:1/mftiko?sslmode=disable"
)

func authConfig(t *testing.T, log zerolog.Logger, dsn string, now func() time.Time) Config {
	t.Helper()
	deploy := deployDoc(
		map[string]string{"controller": "tw", "md-tw-1": "tw"},
		map[string]string{"md-tw-1": "md"},
	)
	conf, err := json.Marshal(map[string]any{
		"listen": "127.0.0.1:0",
		"allow":  []string{"*"},
		"users": []any{
			map[string]string{"name": "ada", "token_sha256": tokenHash(tokenAda)},
			map[string]string{"name": "bea", "token_sha256": tokenHash(tokenBea)},
			map[string]string{"name": "short", "token_sha256": tokenHash(tokenShort)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := loadWithin(t, deploy, string(conf), Input{
		AccountKeys: testAccountKeys,
		PostgresDSN: dsn,
		Mirror: state.MirrorOptions{
			Poll:       100 * time.Millisecond,
			MinBackoff: 20 * time.Millisecond,
			MaxBackoff: 200 * time.Millisecond,
		},
		Log: log,
		Now: now,
	})
	cfg.storeDSN = deadDSN
	return cfg
}

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

type apiCall struct {
	method        string
	path          string
	bearer        string
	authorization string
	cookie        string
	body          string
	contentType   string
	header        http.Header
}

func (c apiCall) do(t *testing.T, client *http.Client, base string) (int, http.Header, []byte) {
	t.Helper()
	var rdr io.Reader
	if c.body != "" {
		rdr = strings.NewReader(c.body)
	}
	req, err := http.NewRequest(c.method, base+c.path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	if c.contentType != "" {
		req.Header.Set("Content-Type", c.contentType)
	}
	switch {
	case c.authorization != "":
		req.Header.Set("Authorization", c.authorization)
	case c.bearer != "":
		req.Header.Set("Authorization", "Bearer "+c.bearer)
	}
	if c.cookie != "" {
		req.Header.Set("Cookie", cookieName+"="+c.cookie)
	}
	for k, vs := range c.header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, b
}

func mustProblem(t *testing.T, body []byte, status int, code string) {
	t.Helper()
	var p struct {
		Type   string `json:"type"`
		Code   string `json:"code"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		t.Fatalf("%s: %v", body, err)
	}
	if p.Type != "about:blank" || p.Code != code || p.Status != status {
		t.Fatalf("problem %+v from %s", p, body)
	}
}

func sessionCookie(t *testing.T, hdr http.Header) *http.Cookie {
	t.Helper()
	resp := &http.Response{Header: hdr}
	for _, c := range resp.Cookies() {
		if c.Name == cookieName {
			return c
		}
	}
	t.Fatalf("no %s cookie in %v", cookieName, hdr.Values("Set-Cookie"))
	return nil
}

func assertSecureCookie(t *testing.T, hdr http.Header, cleared bool) *http.Cookie {
	t.Helper()
	c := sessionCookie(t, hdr)
	raw := strings.Join(hdr.Values("Set-Cookie"), "\n")
	if !c.Secure || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode || c.Path != "/" {
		t.Fatalf("cookie flags %+v raw %q", c, raw)
	}
	if !strings.Contains(raw, "Secure") || !strings.Contains(raw, "HttpOnly") || !strings.Contains(raw, "SameSite=Strict") {
		t.Fatalf("raw cookie %q", raw)
	}
	if cleared && !strings.Contains(raw, "Max-Age=0") {
		t.Fatalf("logout cookie raw %q", raw)
	}
	return c
}

func TestBearerParsing(t *testing.T) {
	r := httptestNew(http.MethodGet, "/")
	if _, ok := bearer(r); ok {
		t.Fatal("missing Authorization counted as bearer")
	}
	r.Header.Set("Authorization", "Basic abc")
	if _, ok := bearer(r); ok {
		t.Fatal("basic counted as bearer")
	}
	r.Header.Set("Authorization", "Bearer ")
	tok, ok := bearer(r)
	if !ok || tok != "" {
		t.Fatalf("empty bearer (%q, %v)", tok, ok)
	}
	r.Header.Set("Authorization", "Bearer")
	tok, ok = bearer(r)
	if !ok || tok != "" {
		t.Fatalf("bare scheme (%q, %v)", tok, ok)
	}
	r.Header.Set("Authorization", "bearer "+tokenAda)
	tok, ok = bearer(r)
	if !ok || tok != tokenAda {
		t.Fatalf("scheme case (%q, %v)", tok, ok)
	}
}

func httptestNew(method, path string) *http.Request {
	req, err := http.NewRequest(method, path, nil)
	if err != nil {
		panic(err)
	}
	return req
}

// TestStaticTokens is what a program does, with Postgres away: the tokens of the config need nothing else (E26-D005).
func TestStaticTokens(t *testing.T) {
	buf := &lockedBuf{}
	cfg := authConfig(t, zerolog.New(buf).Level(zerolog.InfoLevel), deadDSN, nil)
	r := startRunning(t, cfg, buf)
	base := "http://" + r.s.Addr()
	client := &http.Client{Timeout: 5 * time.Second}

	code, hdr, body := (apiCall{method: http.MethodGet, path: "/healthz"}).do(t, client, base)
	if code != http.StatusOK || !requestIDHeader(hdr.Get(headerRequestID)) {
		t.Fatalf("healthz %d id %q body %s", code, hdr.Get(headerRequestID), body)
	}

	bogus := "bogus-SECRET-do-not-echo"
	for _, tc := range []struct {
		name string
		call apiCall
	}{
		{"nobody", apiCall{}},
		{"a bearer that is no token", apiCall{bearer: bogus}},
		{"an empty bearer", apiCall{authorization: "Bearer "}},
		{"a cookie of before E26", apiCall{cookie: "eyJuYW1lIjoiYWRhIn0." + bogus}},
		{"another scheme", apiCall{authorization: "Basic abc"}},
	} {
		tc.call.method, tc.call.path = http.MethodGet, "/api/v1/auth/me"
		code, _, body := tc.call.do(t, client, base)
		if code != http.StatusUnauthorized || strings.Contains(string(body), bogus) {
			t.Fatalf("%s: %d %s", tc.name, code, body)
		}
		mustProblem(t, body, http.StatusUnauthorized, "unauthenticated")
	}

	fromClient := http.Header{"X-Request-Id": {"from-client"}}
	code, hdr, body = (apiCall{method: http.MethodGet, path: "/api/v1/auth/me", bearer: tokenAda, header: fromClient}).do(t, client, base)
	if code != http.StatusOK || !strings.Contains(string(body), `"expires_at":null`) || !strings.Contains(string(body), `"name":"ada"`) {
		t.Fatalf("bearer me %d %s", code, body)
	}
	if hdr.Get(headerRequestID) == "from-client" || !requestIDHeader(hdr.Get(headerRequestID)) {
		t.Fatalf("request id %q", hdr.Get(headerRequestID))
	}
	// A short token is accepted: the API has only its hash (E10-D055).
	code, _, body = (apiCall{method: http.MethodGet, path: "/api/v1/auth/me", bearer: tokenShort}).do(t, client, base)
	if code != http.StatusOK || !strings.Contains(string(body), `"name":"short"`) {
		t.Fatalf("short token %d %s", code, body)
	}

	code, _, body = (apiCall{method: http.MethodGet, path: "/api/v1/sessions", bearer: tokenAda}).do(t, client, base)
	if code != http.StatusOK {
		t.Fatalf("sessions %d %s", code, body)
	}
	var listed apiv1.SessionList
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("sessions %s: %v", body, err)
	}
	if len(listed.Items) != 0 || listed.Freshness.ControllerAbsent || !slices.Contains(listed.Freshness.UnavailableRegions, "tw") {
		t.Fatalf("sessions %+v", listed)
	}

	// A bearer write needs no Content-Type, with a body or without one (E10-D110).
	code, _, body = (apiCall{method: http.MethodPost, path: "/api/v1/auth/logout", bearer: tokenAda}).do(t, client, base)
	if code != http.StatusNoContent {
		t.Fatalf("bearer write without a body %d %s", code, body)
	}
	code, _, body = (apiCall{
		method: http.MethodPost, path: "/api/v1/sessions", bearer: tokenAda,
		contentType: "text/plain", body: "x",
	}).do(t, client, base)
	if code != http.StatusBadRequest || strings.Contains(string(body), "Content-Type") {
		t.Fatalf("bearer write with text/plain reaches the handler: %d %s", code, body)
	}
	code, _, body = (apiCall{method: http.MethodPost, path: "/api/v1/sessions", contentType: "text/plain", body: "x"}).do(t, client, base)
	if code != http.StatusUnauthorized {
		t.Fatalf("anon write %d %s", code, body)
	}
	code, _, body = (apiCall{method: http.MethodGet, path: "/api/v1/events", bearer: tokenAda}).do(t, client, base)
	if code != http.StatusBadRequest {
		t.Fatalf("events without topics %d %s", code, body)
	}
	mustProblem(t, body, http.StatusBadRequest, "validation_failed")

	// It has no account to look after.
	for _, c := range []apiCall{
		{method: http.MethodPut, path: "/api/v1/auth/password", body: `{"current_password":"a","new_password":"b"}`},
		{method: http.MethodGet, path: "/api/v1/auth/identities"},
		{method: http.MethodGet, path: "/api/v1/auth/tokens"},
		{method: http.MethodDelete, path: "/api/v1/auth/identities/google"},
	} {
		c.bearer = tokenAda
		if code, _, body := c.do(t, client, base); code != http.StatusNotFound {
			t.Fatalf("%s %s with a static token: %d %s", c.method, c.path, code, body)
		}
	}

	// Without Postgres nobody can sign in, and it says so rather than that the password is wrong.
	for _, c := range []apiCall{
		{method: http.MethodGet, path: "/api/v1/auth/methods"},
		{method: http.MethodPost, path: "/api/v1/auth/login", contentType: "application/json", body: loginJSON("ada", testPassword)},
		{method: http.MethodPost, path: "/api/v1/auth/setup", contentType: "application/json", body: loginJSON("ada", testPassword)},
		{method: http.MethodGet, path: "/api/v1/auth/me", cookie: "mfs_" + strings.Repeat("A", 43)},
	} {
		code, _, body := c.do(t, client, base)
		if code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s without Postgres: %d %s", c.method, c.path, code, body)
		}
		mustProblem(t, body, http.StatusServiceUnavailable, "storage_unavailable")
	}

	log := buf.String()
	for _, secret := range []string{tokenAda, tokenBea, bogus, testPassword} {
		if strings.Contains(log, secret) {
			t.Fatalf("log contains %q\n%s", secret, log)
		}
	}
}
