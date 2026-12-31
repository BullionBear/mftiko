package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"maps"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/api/users"
)

// Signing in with a password, and who a request is from (E26-D001–E26-D003, E10-D050, E10-D051). OAuth is in oauth.go.
const (
	// cookieName is the console session cookie (OpenAPI cookieAuth). Its value is a session token.
	cookieName = "mftiko_session"
	// sessionRecheck is how long a replica goes on accepting a session it has just checked. Signing out elsewhere, or a new
	// password, reaches it within that time (E26-D002).
	sessionRecheck = 30 * time.Second
	// wrongPasswordDelay is how long the next check waits after a wrong password (E26-D003).
	wrongPasswordDelay = time.Second
	// authTimeout bounds what one request asks of Postgres here, bcrypt included.
	authTimeout = 5 * time.Second
	// headerRequestID is the response header carrying the server-generated id (E10-D053).
	headerRequestID = "X-Request-Id"
)

// What a request was authenticated with, in the audit (E26-D009). It is empty when nothing was, as for a sign-in.
const (
	viaConsole = "console" // a session, as the cookie
	viaCLI     = "cli"     // a session, as a bearer
	viaToken   = "token"   // a token somebody made in the console
	viaConfig  = "config"  // a static token of the API JSON
)

// identity is who this request authenticated as.
type identity struct {
	name      string
	auth      string
	tokenName string    // of a token, made or static
	session   string    // the session token; empty for the other two, which cannot look after an account
	expires   time.Time // of the session
	cookie    bool
}

func (s *Server) clock() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

var oauthPath = regexp.MustCompile(`^/api/v1/auth/oauth/[a-z]+/(start|callback)$`)

// publicRoute is what somebody who is not signed in yet may call.
func publicRoute(r *http.Request) bool {
	switch r.Method + " " + requestPath(r) {
	case "POST /api/v1/auth/login", "POST /api/v1/auth/setup", "GET /api/v1/auth/methods":
		return true
	}
	return r.Method == http.MethodGet && oauthPath.MatchString(requestPath(r))
}

func isWrite(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

// bearerAuthed reports whether the request was authenticated with a bearer token. Public routes and cookie
// requests are not (E10-D110).
func bearerAuthed(st *accessState) bool {
	return st.actor != nil && !st.actor.cookie
}

func jsonContentType(r *http.Request) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && media == "application/json"
}

// bearer reports whether an Authorization Bearer credential is present (E10-D051). An empty token is
// still present: it is an invalid bearer, not an invitation to try the cookie. A value of "Bearer"
// with no token is the same, including when the transport drops the trailing space.
func bearer(r *http.Request) (string, bool) {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if h == "" {
		return "", false
	}
	scheme, rest, found := strings.Cut(h, " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	if !found {
		return "", true
	}
	return strings.TrimSpace(rest), true
}

// userForToken hashes token and compares it with every configured digest. It always scans the
// whole list, so which user matched does not decide how long the compare runs.
func (s *Server) userForToken(token string) (User, bool) {
	sum := sha256.Sum256([]byte(token))
	var found User
	ok := false
	for _, u := range s.cfg.Users {
		if subtle.ConstantTimeCompare(sum[:], u.Token[:]) == 1 {
			found = u
			ok = true
		}
	}
	return found, ok
}

func setSessionCookie(w http.ResponseWriter, value string, exp, now time.Time) {
	maxAge := int(exp.Sub(now).Seconds())
	if maxAge < 0 {
		maxAge = 0
	}
	http.SetCookie(w, &http.Cookie{
		Name:     cookieName,
		Value:    value,
		Path:     "/",
		Expires:  exp.UTC(),
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   true, // always, including plaintext dev HTTP (E10-D050)
		SameSite: http.SameSiteStrictMode,
	})
}

func clearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     cookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
		Secure:   true,
		SameSite: http.SameSiteStrictMode,
	})
}

// credentialCache is the sessions and the tokens this replica has checked lately, by themselves. While Postgres is away
// the ones in it still hold, so that the console can show what the mirror has (E10-D014).
type credentialCache struct {
	mu sync.Mutex
	m  map[string]credential
}

// credential is whose a session or a token is. tokenName is empty for a session, and expires is zero for a token.
type credential struct {
	name, tokenName  string
	expires, checked time.Time
}

func (c credential) expired(now time.Time) bool { return !c.expires.IsZero() && !now.Before(c.expires) }

func (c *credentialCache) get(secret string) (credential, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	got, ok := c.m[secret]
	return got, ok
}

func (c *credentialCache) put(secret string, v credential) {
	c.drop(func(_ string, old credential) bool { return old.expired(v.checked) })
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]credential{}
	}
	c.m[secret] = v
}

// drop forgets the ones f says, so that the next request asks Postgres.
func (c *credentialCache) drop(f func(secret string, v credential) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	maps.DeleteFunc(c.m, f)
}

func (c *credentialCache) dropSecret(secret string) {
	c.drop(func(s string, _ credential) bool { return s == secret })
}

// credential is whose secret is, a session or a token, or users.ErrNotFound.
func (s *Server) credential(ctx context.Context, secret string) (credential, error) {
	if !users.IsSession(secret) && !users.IsToken(secret) {
		return credential{}, users.ErrNotFound
	}
	now := s.clock()
	had, ok := s.credentials.get(secret)
	ok = ok && !had.expired(now)
	if ok && now.Sub(had.checked) < sessionRecheck {
		return had, nil
	}
	got := credential{checked: now}
	err := s.withUsers(ctx, func(ctx context.Context, db users.DB) (err error) {
		if users.IsToken(secret) {
			got.name, got.tokenName, err = users.UseToken(ctx, db, secret, now)
		} else {
			got.name, got.expires, err = users.Session(ctx, db, secret, now)
		}
		return err
	})
	switch {
	case err == nil:
		s.credentials.put(secret, got)
		return got, nil
	case errors.Is(err, users.ErrNotFound):
		s.credentials.dropSecret(secret)
		return credential{}, err
	case ok:
		return had, nil
	default:
		return credential{}, err
	}
}

// cookieSession is the session token in the cookie, or "". A token is a bearer only.
func cookieSession(r *http.Request) string {
	if c, err := r.Cookie(cookieName); err == nil && users.IsSession(c.Value) {
		return c.Value
	}
	return ""
}

// authenticate accepts a bearer or, when there is none, the session cookie (E10-D051). A bearer is a static token of the
// config, a token somebody made, or a session; one that is none of them is 401 even if the cookie would have passed.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, st *accessState) bool {
	secret, isBearer := bearer(r)
	if !isBearer {
		secret = cookieSession(r)
	} else if user, ok := s.userForToken(secret); ok {
		st.actor = &identity{name: user.Name, auth: viaConfig, tokenName: user.Name}
		return true
	}
	got, err := s.credential(r.Context(), secret)
	switch {
	case err == nil && got.tokenName != "":
		st.actor = &identity{name: got.name, auth: viaToken, tokenName: got.tokenName}
		return true
	case err == nil:
		st.actor = &identity{name: got.name, auth: viaConsole, session: secret, expires: got.expires, cookie: !isBearer}
		if isBearer {
			st.actor.auth = viaCLI
		}
		return true
	case !errors.Is(err, users.ErrNotFound):
		s.usersUnavailable(w, err)
	case users.IsSession(secret):
		unauthenticated(w, "the session has ended; sign in again")
	case isBearer:
		unauthenticated(w, "invalid bearer token")
	default:
		unauthenticated(w, "authentication required")
	}
	return false
}

func unauthenticated(w http.ResponseWriter, detail string) {
	writeProblem(w, http.StatusUnauthorized, apiv1.ErrorCodeUnauthenticated, http.StatusText(http.StatusUnauthorized), detail, nil)
}

// usersUnavailable is the answer when Postgres could not say who somebody is. The log has why: a migration that was
// not applied looks the same from outside.
func (s *Server) usersUnavailable(w http.ResponseWriter, err error) {
	s.log.Warn().Err(err).Msg("users")
	writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeStorageUnavailable, http.StatusText(http.StatusServiceUnavailable), "users are unavailable: the database did not answer", nil)
}

// guess is withUsers for an f that checks or makes a password. They run one at a time in this process, and a wrong password
// holds the next one back for a moment: that is the whole limit on guessing, and nobody can be locked out (E26-D003).
func (s *Server) guess(ctx context.Context, f func(ctx context.Context, db users.DB) error) error {
	s.guessing.Lock()
	defer s.guessing.Unlock()
	err := s.withUsers(ctx, f)
	if errors.Is(err, users.ErrWrongPassword) {
		s.sleep(s.guessDelay)
	}
	return err
}

// withUsers runs f with the database and authTimeout to use it in.
func (s *Server) withUsers(ctx context.Context, f func(ctx context.Context, db users.DB) error) error {
	pool, err := s.db()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, authTimeout)
	defer cancel()
	return f(ctx, pool)
}

func badJSON(w http.ResponseWriter) {
	writeProblem(w, http.StatusBadRequest, apiv1.ErrorCodeValidationFailed, http.StatusText(http.StatusBadRequest), "request body is not JSON", nil)
}

// required is a field error for each {path, value} whose value is empty.
func required(fields ...[2]string) []apiv1.FieldError {
	var out []apiv1.FieldError
	for _, f := range fields {
		if f[1] == "" {
			out = append(out, apiv1.FieldError{Path: f[0], Reason: "required"})
		}
	}
	return out
}

// loginBody is the username and password of Login and Setup. false: it has answered 400.
func loginBody(w http.ResponseWriter, r *http.Request) (name, password string, ok bool) {
	var req apiv1.LoginRequest
	if decodeBody(r, &req) != nil {
		badJSON(w)
		return "", "", false
	}
	name, password = strings.TrimSpace(req.Username), deref(req.Password)
	if missing := required([2]string{"/username", name}, [2]string{"/password", password}); len(missing) > 0 {
		writeFields(w, missing)
		return "", "", false
	}
	return name, password, true
}

// signIn starts a session for name and sends its cookie, before the caller writes the status.
func (s *Server) signIn(w http.ResponseWriter, r *http.Request, name string) error {
	return s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
		now := s.clock()
		token, expires, err := users.NewSession(ctx, db, name, now)
		if err != nil {
			return err
		}
		setSessionCookie(w, token, expires, now)
		if st := accessFrom(r.Context()); st != nil {
			st.actor = &identity{name: name, session: token, expires: expires, cookie: true}
		}
		return nil
	})
}

// GetAuthMethods is what the login page needs before anybody has signed in.
func (s *Server) GetAuthMethods(w http.ResponseWriter, r *http.Request) {
	out := apiv1.AuthMethods{Providers: []apiv1.AuthProvider{}}
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
		any, err := users.Any(ctx, db)
		out.SetupRequired = !any
		return err
	})
	if err != nil {
		s.usersUnavailable(w, err)
		return
	}
	for _, c := range s.cfg.OAuth {
		out.Providers = append(out.Providers, apiv1.AuthProvider{Id: c.id, Label: c.label})
	}
	writeJSON(w, http.StatusOK, out)
}

// Setup creates the first user and signs them in (E26-D001).
func (s *Server) Setup(w http.ResponseWriter, r *http.Request) {
	name, password, ok := loginBody(w, r)
	if !ok {
		return
	}
	err := s.guess(r.Context(), func(ctx context.Context, db users.DB) error {
		return users.First(ctx, db, name, password, s.clock())
	})
	if err == nil {
		s.log.Info().Str("user", name).Str("remote", r.RemoteAddr).Msg("first user created")
		err = s.signIn(w, r, name)
	}
	var bad *users.InvalidError
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.As(err, &bad):
		writeFields(w, []apiv1.FieldError{{Path: "/" + bad.Field, Reason: bad.Reason}})
	case errors.Is(err, users.ErrExists):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeConflict, http.StatusText(http.StatusConflict), "there is a user already; sign in", nil)
	default:
		s.usersUnavailable(w, err)
	}
}

// Login exchanges a username and a password for a session (E26-D002). The password is not logged and is removed from the
// audit body before the row is queued.
func (s *Server) Login(w http.ResponseWriter, r *http.Request) {
	name, password, ok := loginBody(w, r)
	if !ok {
		return
	}
	err := s.guess(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		name, err = users.Authenticate(ctx, db, name, password)
		return err
	})
	if err == nil {
		err = s.signIn(w, r, name)
	}
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, users.ErrWrongPassword):
		unauthenticated(w, "wrong username or password")
	default:
		s.usersUnavailable(w, err)
	}
}

// Logout ends the session and clears the cookie. A token has no session to end.
func (s *Server) Logout(w http.ResponseWriter, r *http.Request) {
	if st := accessFrom(r.Context()); st != nil && st.actor != nil && st.actor.session != "" {
		err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
			return users.EndSession(ctx, db, st.actor.session)
		})
		if err != nil {
			s.usersUnavailable(w, err)
			return
		}
		s.credentials.dropSecret(st.actor.session)
	}
	clearSessionCookie(w)
	w.WriteHeader(http.StatusNoContent)
}

// GetMe returns the authenticated user. expires_at is null for a token (the generated Me type has no omitempty on that
// field).
func (s *Server) GetMe(w http.ResponseWriter, r *http.Request) {
	st := accessFrom(r.Context())
	if st == nil || st.actor == nil {
		unauthenticated(w, "authentication required")
		return
	}
	me := apiv1.Me{Name: st.actor.name}
	if !st.actor.expires.IsZero() {
		t := st.actor.expires.UTC()
		me.ExpiresAt = &t
	}
	writeJSON(w, http.StatusOK, me)
}

// ownUser is who is signed in, for the routes about themselves. A token gets 404, one they made too: whoever finds it must
// not be able to make another, or to change the password (E26-D008).
func ownUser(w http.ResponseWriter, r *http.Request) (*identity, bool) {
	st := accessFrom(r.Context())
	if st == nil || st.actor == nil || st.actor.session == "" {
		writeProblem(w, http.StatusNotFound, apiv1.ErrorCodeNotFound, http.StatusText(http.StatusNotFound), "only somebody who is signed in can do this, not a token", nil)
		return nil, false
	}
	return st.actor, true
}

// ChangePassword replaces the caller's password and ends their other sessions (E26-D002).
func (s *Server) ChangePassword(w http.ResponseWriter, r *http.Request) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	var req apiv1.PasswordChange
	if decodeBody(r, &req) != nil {
		badJSON(w)
		return
	}
	current, next := deref(req.CurrentPassword), deref(req.NewPassword)
	if missing := required([2]string{"/current_password", current}, [2]string{"/new_password", next}); len(missing) > 0 {
		writeFields(w, missing)
		return
	}
	err := s.guess(r.Context(), func(ctx context.Context, db users.DB) error {
		return users.ChangePassword(ctx, db, me.name, current, next, me.session, s.clock())
	})
	var bad *users.InvalidError
	switch {
	case err == nil:
		s.credentials.drop(func(secret string, v credential) bool { return v.name == me.name && secret != me.session })
		w.WriteHeader(http.StatusNoContent)
	case errors.As(err, &bad):
		writeFields(w, []apiv1.FieldError{{Path: "/new_password", Reason: bad.Reason}})
	case errors.Is(err, users.ErrWrongPassword), errors.Is(err, users.ErrNotFound): // not found: changed just now
		// Not 401: the console would take that for the end of the session.
		writeFields(w, []apiv1.FieldError{{Path: "/current_password", Reason: "is wrong"}})
	default:
		s.usersUnavailable(w, err)
	}
}
