package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/api/users"
	"github.com/BullionBear/mftiko/internal/platform/kv/kvtest"
)

func loginJSON(name, password string) string {
	b, _ := json.Marshal(map[string]string{"username": name, "password": password})
	return string(b)
}

// signInEnv is an API with a Postgres of its own, reached through a proxy that can be cut.
type signInEnv struct {
	t      *testing.T
	s      *Server
	base   string
	clock  *testClock
	log    *lockedBuf
	proxy  *kvtest.Proxy
	client *http.Client
}

func newSignInEnv(t *testing.T, edit func(*Config)) *signInEnv {
	t.Helper()
	srv := shared.Take(t)
	proxy := kvtest.NewProxy(t, srv)
	e := &signInEnv{t: t, clock: &testClock{t: time.Now().UTC().Truncate(time.Second)}, log: &lockedBuf{}, proxy: proxy}
	cfg := authConfig(t, zerolog.New(e.log).Level(zerolog.InfoLevel), proxy.DSN(srv), e.clock.Now)
	if edit != nil {
		edit(&cfg)
	}
	r := startRunning(t, cfg, e.log)
	e.s, e.base = r.s, "http://"+r.s.Addr()
	e.s.guessDelay = time.Millisecond
	e.client = &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return e
}

func (e *signInEnv) do(c apiCall) (int, http.Header, []byte) {
	e.t.Helper()
	return c.do(e.t, e.client, e.base)
}

func (e *signInEnv) post(path, body string) (int, http.Header, []byte) {
	e.t.Helper()
	return e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/" + path, contentType: "application/json", body: body})
}

// signIn logs in and returns the session token.
func (e *signInEnv) signIn(name, password string) string {
	e.t.Helper()
	code, hdr, body := e.post("login", loginJSON(name, password))
	if code != http.StatusNoContent || len(body) != 0 {
		e.t.Fatalf("login %s: %d %s", name, code, body)
	}
	return assertSecureCookie(e.t, hdr, false).Value
}

func (e *signInEnv) setup() string {
	e.t.Helper()
	code, hdr, body := e.post("setup", loginJSON("Yite", testPassword))
	if code != http.StatusNoContent {
		e.t.Fatalf("setup: %d %s", code, body)
	}
	return assertSecureCookie(e.t, hdr, false).Value
}

// me is who a token is, as a cookie and as a bearer, or "" when both are 401.
func (e *signInEnv) me(token string) string {
	e.t.Helper()
	var names [2]string
	for i, c := range []apiCall{{cookie: token}, {bearer: token}} {
		c.method, c.path = http.MethodGet, "/api/v1/auth/me"
		code, _, body := e.do(c)
		var me apiv1.Me
		switch {
		case code == http.StatusUnauthorized:
		case code != http.StatusOK || json.Unmarshal(body, &me) != nil || me.ExpiresAt == nil:
			e.t.Fatalf("me: %d %s", code, body)
		}
		names[i] = me.Name
	}
	if names[0] != names[1] {
		e.t.Fatalf("the cookie is %q and the bearer %q", names[0], names[1])
	}
	return names[0]
}

func (e *signInEnv) methods() apiv1.AuthMethods {
	e.t.Helper()
	var m apiv1.AuthMethods
	if code, body := getJSON(e.t, e.base+"/api/v1/auth/methods", &m); code != http.StatusOK {
		e.t.Fatalf("methods: %d %s", code, body)
	}
	return m
}

func TestSetup(t *testing.T) {
	e := newSignInEnv(t, nil)
	if m := e.methods(); !m.SetupRequired || m.Providers == nil || len(m.Providers) != 0 {
		t.Fatalf("methods of a new deployment %+v", m)
	}
	for _, tc := range []struct{ name, password, field string }{
		{"", testPassword, "/username"},
		{"yite", "", "/password"},
		{"yi te", testPassword, "/username"},
		{"-yite", testPassword, "/username"},
		{strings.Repeat("y", 65), testPassword, "/username"},
		{"yite", "eleven char", "/password"},
		{"yite", strings.Repeat("x", 73), "/password"},
	} {
		code, _, body := e.post("setup", loginJSON(tc.name, tc.password))
		if code != http.StatusBadRequest || !strings.Contains(string(body), `"`+tc.field+`"`) || tc.password != "" && strings.Contains(string(body), tc.password) {
			t.Fatalf("setup %q %q: %d %s", tc.name, tc.password, code, body)
		}
	}
	if code, _, body := e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/setup", contentType: "text/plain", body: loginJSON("yite", testPassword)}); code != http.StatusBadRequest {
		t.Fatalf("setup as text/plain: %d %s", code, body)
	}

	// Several browsers at once: one of them gets the account.
	codes := make([]int, 4)
	tokens := make([]string, len(codes))
	var wg sync.WaitGroup
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var hdr http.Header
			codes[i], hdr, _ = e.post("setup", loginJSON(fmt.Sprintf("user%d", i), testPassword))
			if codes[i] == http.StatusNoContent {
				tokens[i] = sessionCookie(t, hdr).Value
			}
		}()
	}
	wg.Wait()
	made := 0
	for i, code := range codes {
		switch code {
		case http.StatusNoContent:
			made++
			if got := e.me(tokens[i]); got != fmt.Sprintf("user%d", i) {
				t.Fatalf("user%d is signed in as %q", i, got)
			}
		case http.StatusConflict:
		default:
			t.Fatalf("setup %d", code)
		}
	}
	if made != 1 || e.methods().SetupRequired {
		t.Fatalf("%d accounts, methods %+v", made, e.methods())
	}
}

func TestSignInAndOut(t *testing.T) {
	e := newSignInEnv(t, nil)
	first := e.setup()
	if got := e.me(first); got != "Yite" {
		t.Fatalf("signed in as %q", got)
	}
	for _, tc := range []struct{ name, password string }{{"yite", testPassword + "x"}, {"nobody", testPassword}, {"yite", strings.Repeat("x", 100)}} {
		code, hdr, body := e.post("login", loginJSON(tc.name, tc.password))
		if code != http.StatusUnauthorized || hdr.Get("Set-Cookie") != "" || !strings.Contains(string(body), "wrong username or password") {
			t.Fatalf("login %s: %d %s", tc.name, code, body)
		}
	}
	if code, _, body := e.post("login", `{"token":"`+tokenAda+`"}`); code != http.StatusBadRequest || !strings.Contains(string(body), `"/username"`) || strings.Contains(string(body), tokenAda) {
		t.Fatalf("login with a token: %d %s", code, body)
	}
	if code, _, body := e.post("login", `nope`); code != http.StatusBadRequest {
		t.Fatalf("login with no JSON: %d %s", code, body)
	}

	second := e.signIn(" yITE ", testPassword)
	if first == second || e.me(second) != "Yite" {
		t.Fatal("the second sign-in is not a session of its own")
	}
	// The bearer goes before the cookie, and one that is wrong does not fall back to it (E10-D051).
	code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/me", bearer: tokenBea, cookie: second})
	if code != http.StatusOK || !strings.Contains(string(body), `"name":"bea"`) {
		t.Fatalf("bearer and cookie: %d %s", code, body)
	}
	if code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/me", authorization: "Bearer ", cookie: second}); code != http.StatusUnauthorized {
		t.Fatalf("empty bearer and a cookie: %d %s", code, body)
	}

	// The Content-Type rule is for the cookie, not for the same token as a bearer (E10-D110).
	if code, _, body := e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/logout", cookie: second}); code != http.StatusBadRequest || !strings.Contains(string(body), "Content-Type") {
		t.Fatalf("cookie write without Content-Type: %d %s", code, body)
	}
	code, hdr, body := e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/logout", cookie: second, contentType: "application/json"})
	if code != http.StatusNoContent {
		t.Fatalf("logout: %d %s", code, body)
	}
	assertSecureCookie(t, hdr, true)
	if e.me(second) != "" || e.me(first) != "Yite" {
		t.Fatal("logout ended the wrong session, or none")
	}
	if code, _, body := e.do(apiCall{method: http.MethodPost, path: "/api/v1/auth/logout", bearer: first}); code != http.StatusNoContent || e.me(first) != "" {
		t.Fatalf("logout of a bearer session: %d %s", code, body)
	}
	for _, secret := range []string{first, second, testPassword} {
		if strings.Contains(e.log.String(), secret) {
			t.Fatal("a secret is in the log")
		}
	}
}

func TestSessionEnds(t *testing.T) {
	e := newSignInEnv(t, nil)
	token := e.setup()
	start := e.clock.Now()
	e.clock.Set(start.Add(users.SessionTTL - time.Second))
	if e.me(token) != "Yite" {
		t.Fatal("ended early")
	}
	e.clock.Set(start.Add(users.SessionTTL)) // within sessionRecheck of the last look
	if e.me(token) != "" {
		t.Fatal("still there at its end")
	}
}

// While Postgres is away, a session this replica knows goes on, and one it does not know is 503 and not 401: a 401 would
// send everybody to the login page.
func TestSessionWithoutPostgres(t *testing.T) {
	e := newSignInEnv(t, nil)
	known := e.setup()
	unknown := e.signIn("yite", testPassword)
	if e.me(known) != "Yite" {
		t.Fatal("not signed in")
	}
	e.proxy.Cut()
	e.clock.Set(e.clock.Now().Add(sessionRecheck + time.Second))
	if e.me(known) != "Yite" {
		t.Fatal("a session that was checked is gone with Postgres")
	}
	if code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/me", cookie: unknown}); code != http.StatusServiceUnavailable {
		t.Fatalf("a session never checked: %d %s", code, body)
	}
	e.proxy.Restore()
	until(t, 10*time.Second, "Postgres back", func() error {
		if code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/me", cookie: unknown}); code != http.StatusOK {
			return fmt.Errorf("%d %s", code, body)
		}
		return nil
	})
}

func TestChangePassword(t *testing.T) {
	const next = "another good password"
	e := newSignInEnv(t, nil)
	here := e.setup()
	there := e.signIn("yite", testPassword)
	if e.me(here) == "" || e.me(there) == "" {
		t.Fatal("not signed in")
	}
	change := func(current, next string) (int, []byte) {
		b, _ := json.Marshal(map[string]string{"current_password": current, "new_password": next})
		code, _, body := e.do(apiCall{method: http.MethodPut, path: "/api/v1/auth/password", cookie: here, contentType: "application/json", body: string(b)})
		return code, body
	}
	for _, tc := range []struct{ current, next, field string }{
		{"", next, "/current_password"},
		{testPassword, "", "/new_password"},
		{"not my password", next, "/current_password"},
		{testPassword, "short", "/new_password"},
	} {
		if code, body := change(tc.current, tc.next); code != http.StatusBadRequest || !strings.Contains(string(body), `"`+tc.field+`"`) {
			t.Fatalf("change %q to %q: %d %s", tc.current, tc.next, code, body)
		}
	}
	if code, body := change(testPassword, next); code != http.StatusNoContent {
		t.Fatalf("change: %d %s", code, body)
	}
	if e.me(here) != "Yite" || e.me(there) != "" {
		t.Fatal("the session that changed it goes on and the others end")
	}
	if code, _, _ := e.post("login", loginJSON("yite", testPassword)); code != http.StatusUnauthorized {
		t.Fatalf("the old password: %d", code)
	}
	e.signIn("yite", next)
}

// One wrong password holds back the next check, whoever makes it (E26-D003).
func TestGuessingIsSlow(t *testing.T) {
	e := newSignInEnv(t, nil)
	e.setup()
	e.s.guessDelay = 300 * time.Millisecond
	const tries = 4
	start := time.Now()
	var wg sync.WaitGroup
	for range tries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if code, _, body := e.post("login", loginJSON("yite", "a wrong password")); code != http.StatusUnauthorized {
				t.Errorf("login: %d %s", code, body)
			}
		}()
	}
	wg.Wait()
	if took := time.Since(start); took < tries*e.s.guessDelay {
		t.Fatalf("%d guesses at once took %s", tries, took)
	}
}

// fakeProvider is an OAuth provider whose account is whatever the test says.
type fakeProvider struct {
	*httptest.Server
	mu   sync.Mutex
	user map[string]any
	last url.Values // of the token request
	fail bool
}

func newFakeProvider(t *testing.T) *fakeProvider {
	p := &fakeProvider{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		p.mu.Lock()
		defer p.mu.Unlock()
		p.last = r.PostForm
		if p.fail {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"the code SECRET-CODE is no good"}`))
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"access_token": "at-" + r.PostForm.Get("code"), "token_type": "Bearer"})
	})
	mux.HandleFunc("GET /user", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer at-SECRET-CODE" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, p.user)
	})
	p.Server = httptest.NewServer(mux)
	t.Cleanup(p.Close)
	return p
}

func (p *fakeProvider) is(user map[string]any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.user = user
}

// oauthEnv has Google and Discord, both answered by one fake.
func oauthEnv(t *testing.T) (*signInEnv, *fakeProvider) {
	p := newFakeProvider(t)
	return newSignInEnv(t, func(c *Config) {
		c.PublicURL = "https://desk.example"
		for _, spec := range oauthProviders {
			spec.tokenURL, spec.userURL = p.URL+"/token", p.URL+"/user"
			c.OAuth = append(c.OAuth, oauthClient{oauthProviderSpec: spec, clientID: "client-" + spec.id, secret: "SECRET-" + spec.id})
		}
	}), p
}

// leave follows the console's link to a provider, and returns the state and the cookie that came with it.
func (e *signInEnv) leave(provider, query, session string) (at *url.URL, cookie *http.Cookie) {
	e.t.Helper()
	code, hdr, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/oauth/" + provider + "/start" + query, cookie: session})
	if code != http.StatusFound {
		e.t.Fatalf("start: %d %s", code, body)
	}
	at, err := url.Parse(hdr.Get("Location"))
	if err != nil {
		e.t.Fatal(err)
	}
	for _, c := range (&http.Response{Header: hdr}).Cookies() {
		if c.Name == oauthCookie {
			cookie = c
		}
	}
	return at, cookie
}

// back is the browser coming from the provider: with the Lax cookie, and without the session's, which is Strict.
func (e *signInEnv) back(provider, query string, cookie *http.Cookie) (string, http.Header) {
	e.t.Helper()
	h := http.Header{}
	if cookie != nil {
		h.Set("Cookie", oauthCookie+"="+cookie.Value)
	}
	code, hdr, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/oauth/" + provider + "/callback?" + query, header: h})
	if code != http.StatusFound {
		e.t.Fatalf("callback: %d %s", code, body)
	}
	return hdr.Get("Location"), hdr
}

func (e *signInEnv) identities(token string) []apiv1.Identity {
	e.t.Helper()
	code, _, body := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/identities", cookie: token})
	var list apiv1.IdentityList
	if code != http.StatusOK || json.Unmarshal(body, &list) != nil || list.Items == nil {
		e.t.Fatalf("identities: %d %s", code, body)
	}
	return list.Items
}

func TestOAuth(t *testing.T) {
	e, p := oauthEnv(t)
	google := map[string]any{"sub": "g-1", "email": "yite@example.com", "email_verified": true}
	p.is(google)
	if m := e.methods(); len(m.Providers) != 2 || m.Providers[0] != (apiv1.AuthProvider{Id: "google", Label: "Google"}) || m.Providers[1].Id != "discord" {
		t.Fatalf("methods %+v", m)
	}
	session := e.setup()

	at, cookie := e.leave("google", "?next="+url.QueryEscape("/sessions?x=1"), "")
	q := at.Query()
	state := q.Get("state")
	if at.Host != "accounts.google.com" || q.Get("client_id") != "client-google" || q.Get("response_type") != "code" ||
		q.Get("redirect_uri") != "https://desk.example/api/v1/auth/oauth/google/callback" || q.Get("code_challenge_method") != "S256" ||
		q.Get("scope") != "openid email" || state == "" || strings.Contains(at.String(), "SECRET") {
		t.Fatalf("sent to %s", at)
	}
	if cookie == nil || cookie.Value != state || !cookie.HttpOnly || !cookie.Secure || cookie.SameSite != http.SameSiteLaxMode || cookie.Path != oauthCookiePath {
		t.Fatalf("state cookie %+v", cookie)
	}

	// Nobody has linked the account: its email makes no user.
	to, hdr := e.back("google", "code=SECRET-CODE&state="+state, cookie)
	if to != "/login?error=not_linked&provider=google" || strings.Contains(strings.Join(hdr.Values("Set-Cookie"), ""), cookieName+"=") {
		t.Fatalf("not linked: %s %v", to, hdr.Values("Set-Cookie"))
	}
	p.mu.Lock()
	sent := p.last
	p.mu.Unlock()
	if sent.Get("client_secret") != "SECRET-google" || sent.Get("grant_type") != "authorization_code" || len(sent.Get("code_verifier")) != 43 ||
		sent.Get("redirect_uri") != "https://desk.example/api/v1/auth/oauth/google/callback" {
		t.Fatalf("token request %v", sent)
	}
	if to, _ := e.back("google", "code=SECRET-CODE&state="+state, cookie); to != "/login?error=expired&provider=google" {
		t.Fatalf("the same state again: %s", to)
	}

	// Linking takes the session; without one it is the login page.
	if at, _ := e.leave("google", "?link=true", ""); at.String() != "/login?next=/settings" {
		t.Fatalf("link without a session: %s", at)
	}
	at, cookie = e.leave("google", "?link=true", session)
	if to, _ := e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/settings?linked=google" {
		t.Fatalf("link: %s", to)
	}
	if ids := e.identities(session); len(ids) != 1 || ids[0].Provider != "google" || ids[0].Label != "yite@example.com" {
		t.Fatalf("identities %+v", ids)
	}

	// Now it signs in, by the account's id and not by its email.
	p.is(map[string]any{"sub": "g-1", "email": "renamed@example.com"})
	at, cookie = e.leave("google", "?next="+url.QueryEscape("/sessions?x=1"), "")
	to, hdr = e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie)
	if to != "/sessions?x=1" || e.me(assertSecureCookie(t, hdr, false).Value) != "Yite" {
		t.Fatalf("sign in: %s", to)
	}
	p.is(map[string]any{"sub": "g-2", "email": "yite@example.com"})
	at, cookie = e.leave("google", "", "")
	if to, _ := e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/login?error=not_linked&provider=google" {
		t.Fatalf("another account with the same email: %s", to)
	}

	// Discord as well, and unlinking.
	p.is(map[string]any{"id": "80351110224678912", "username": "yite"})
	at, cookie = e.leave("discord", "?link=true", session)
	if at.Host != "discord.com" || at.Query().Get("scope") != "identify" {
		t.Fatalf("sent to %s", at)
	}
	if to, _ := e.back("discord", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/settings?linked=discord" {
		t.Fatalf("link discord: %s", to)
	}
	unlink := apiCall{method: http.MethodDelete, path: "/api/v1/auth/identities/google", cookie: session, contentType: "application/json"}
	if code, _, body := e.do(unlink); code != http.StatusNoContent {
		t.Fatalf("unlink: %d %s", code, body)
	}
	if code, _, _ := e.do(unlink); code != http.StatusNotFound {
		t.Fatalf("unlink again: %d", code)
	}
	if ids := e.identities(session); len(ids) != 1 || ids[0].Provider != "discord" {
		t.Fatalf("identities %+v", ids)
	}
	if strings.Contains(e.log.String(), "SECRET") {
		t.Fatalf("a secret is in the log\n%s", e.log.String())
	}
}

func TestOAuthRefuses(t *testing.T) {
	e, p := oauthEnv(t)
	p.is(map[string]any{"sub": "g-1", "email": "yite@example.com"})
	session := e.setup()
	for _, path := range []string{"github/start", "github/callback"} {
		if code, _, _ := e.do(apiCall{method: http.MethodGet, path: "/api/v1/auth/oauth/" + path}); code != http.StatusNotFound {
			t.Fatalf("%s: %d", path, code)
		}
	}

	at, cookie := e.leave("google", "", "")
	state := at.Query().Get("state")
	// Another browser's state, no cookie, or none at all: that is somebody else's sign-in handed to this browser.
	other, _ := e.leave("google", "", "")
	for _, tc := range []struct {
		query  string
		cookie *http.Cookie
	}{
		{"code=SECRET-CODE&state=" + other.Query().Get("state"), cookie},
		{"code=SECRET-CODE&state=" + state, nil},
		{"code=SECRET-CODE", cookie},
		{"code=SECRET-CODE&state=", &http.Cookie{}},
	} {
		if to, _ := e.back("google", tc.query, tc.cookie); to != "/login?error=expired&provider=google" {
			t.Fatalf("callback %s: %s", tc.query, to)
		}
	}
	// A state of one provider is no good at another, and is used up by trying.
	if to, _ := e.back("discord", "code=SECRET-CODE&state="+state, cookie); to != "/login?error=expired&provider=discord" {
		t.Fatalf("google's state at discord: %s", to)
	}

	at, cookie = e.leave("google", "?link=true", session)
	if to, _ := e.back("google", "error=access_denied&state="+at.Query().Get("state"), cookie); to != "/settings?error=denied&provider=google" {
		t.Fatalf("denied: %s", to)
	}
	at, cookie = e.leave("google", "", "")
	e.clock.Set(e.clock.Now().Add(11 * time.Minute))
	if to, _ := e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/login?error=expired&provider=google" {
		t.Fatalf("too old: %s", to)
	}
	for name, breakIt := range map[string]func(){
		"no subject":  func() { p.is(map[string]any{"email": "yite@example.com"}) },
		"token fails": func() { p.mu.Lock(); p.fail = true; p.mu.Unlock() },
	} {
		at, cookie = e.leave("google", "", "")
		breakIt()
		if to, _ := e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/login?error=provider&provider=google" {
			t.Fatalf("%s: %s", name, to)
		}
	}
	if log := e.log.String(); strings.Contains(log, "SECRET") || !strings.Contains(log, "invalid_grant") {
		t.Fatalf("log\n%s", log)
	}
}

func TestConsolePath(t *testing.T) {
	for in, want := range map[string]string{
		"/sessions/ab12cd?x=1#y": "/sessions/ab12cd?x=1#y",
		"":                       "/",
		"sessions":               "/",
		"//evil.example":         "/",
		"/\\evil.example":        "/",
		"https://evil.example":   "/",
		"/a\nb":                  "/",
	} {
		if got := consolePath(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

func TestPublicRoute(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		public       bool
	}{
		{"POST", "/api/v1/auth/login", true},
		{"POST", "/api/v1/auth/setup", true},
		{"GET", "/api/v1/auth/methods", true},
		{"GET", "/api/v1/auth/oauth/google/start", true},
		{"GET", "/api/v1/auth/oauth/google/callback", true},
		{"POST", "/api/v1/auth/oauth/google/start", false},
		{"GET", "/api/v1/auth/oauth/../../sessions/start", false},
		{"GET", "/api/v1/auth/oauth/google/start/x", false},
		{"GET", "/api/v1/auth/login", false},
		{"GET", "/api/v1/auth/me", false},
		{"PUT", "/api/v1/auth/password", false},
		{"GET", "/api/v1/sessions", false},
	} {
		r := &http.Request{Method: tc.method, URL: &url.URL{Path: tc.path}}
		if publicRoute(r) != tc.public {
			t.Errorf("%s %s: public %v", tc.method, tc.path, !tc.public)
		}
	}
}

// A user another one's account is linked to, and the operator's way in.
func TestLinkedElsewhere(t *testing.T) {
	e, p := oauthEnv(t)
	p.is(map[string]any{"sub": "g-1", "email": "yite@example.com"})
	session := e.setup()
	at, cookie := e.leave("google", "?link=true", session)
	e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie)

	pool, err := e.s.db()
	if err != nil {
		t.Fatal(err)
	}
	if name, created, err := users.Set(t.Context(), pool, "second", testPassword, e.clock.Now()); err != nil || !created || name != "second" {
		t.Fatalf("set: %q %v %v", name, created, err)
	}
	second := e.signIn("second", testPassword)
	at, cookie = e.leave("google", "?link=true", second)
	if to, _ := e.back("google", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/settings?error=taken&provider=google" {
		t.Fatalf("link of another user's account: %s", to)
	}
	// The user goes between leaving and coming back.
	at, cookie = e.leave("discord", "?link=true", second)
	if err := users.Delete(t.Context(), pool, "SECOND"); err != nil {
		t.Fatal(err)
	}
	if to, _ := e.back("discord", "code=SECRET-CODE&state="+at.Query().Get("state"), cookie); to != "/login?error=expired&provider=discord" {
		t.Fatalf("link for a user who is gone: %s", to)
	}
	if err := users.Delete(t.Context(), pool, "second"); !errors.Is(err, users.ErrNotFound) {
		t.Fatalf("delete again: %v", err)
	}
}
