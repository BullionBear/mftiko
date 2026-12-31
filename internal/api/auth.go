package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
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

// identity is who this request authenticated as. token and expires are those of the session, and empty for a static token
// of the config, which has no user and no expiry (E26-D005).
type identity struct {
	name    string
	token   string
	expires time.Time
	cookie  bool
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

// sessionCache is the sessions this replica has checked lately, by token. While Postgres is away the ones in it still
// hold, so that the console can show what the mirror has (E10-D014).
type sessionCache struct {
	mu sync.Mutex
	m  map[string]cachedSession
}

type cachedSession struct {
	name             string
	expires, checked time.Time
}

func (c *sessionCache) get(token string) (cachedSession, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	got, ok := c.m[token]
	return got, ok
}

func (c *sessionCache) put(token string, v cachedSession) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[string]cachedSession{}
	}
	for t, old := range c.m {
		if !v.checked.Before(old.expires) {
			delete(c.m, t)
		}
	}
	c.m[token] = v
}

func (c *sessionCache) drop(token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, token)
}

// dropUser forgets name's sessions but keep.
func (c *sessionCache) dropUser(name, keep string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for t, v := range c.m {
		if v.name == name && t != keep {
			delete(c.m, t)
		}
	}
}

// session is who token signed in and until when, or users.ErrNotFound.
func (s *Server) session(ctx context.Context, token string) (string, time.Time, error) {
	if !users.IsToken(token) {
		return "", time.Time{}, users.ErrNotFound
	}
	now := s.clock()
	had, ok := s.sessions.get(token)
	ok = ok && now.Before(had.expires)
	if ok && now.Sub(had.checked) < sessionRecheck {
		return had.name, had.expires, nil
	}
	got := cachedSession{checked: now}
	err := s.withUsers(ctx, func(ctx context.Context, db users.DB) (err error) {
		got.name, got.expires, err = users.Session(ctx, db, token, now)
		return err
	})
	switch {
	case err == nil:
		s.sessions.put(token, got)
		return got.name, got.expires, nil
	case errors.Is(err, users.ErrNotFound):
		s.sessions.drop(token)
		return "", time.Time{}, err
	case ok:
		return had.name, had.expires, nil
	default:
		return "", time.Time{}, err
	}
}

// authenticate accepts a bearer token or, when no bearer is present, the session cookie (E10-D051). A bearer is a static
// token of the config or a session token; one that is neither is 401 even if the cookie would have passed.
func (s *Server) authenticate(w http.ResponseWriter, r *http.Request, st *accessState) bool {
	token, isBearer := bearer(r)
	if isBearer {
		if user, ok := s.userForToken(token); ok {
			st.actor = &identity{name: user.Name}
			return true
		}
	} else if c, err := r.Cookie(cookieName); err == nil {
		token = c.Value
	}
	if token == "" && !isBearer {
		unauthenticated(w, "authentication required")
		return false
	}
	name, expires, err := s.session(r.Context(), token)
	switch {
	case err == nil:
		st.actor = &identity{name: name, token: token, expires: expires, cookie: !isBearer}
		return true
	case !errors.Is(err, users.ErrNotFound):
		s.usersUnavailable(w, err)
	case isBearer && !users.IsToken(token):
		unauthenticated(w, "invalid bearer token")
	default:
		unauthenticated(w, "the session has ended; sign in again")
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
			st.actor = &identity{name: name, token: token, expires: expires, cookie: true}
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

// Logout ends the session and clears the cookie. A static token has no session to end.
func (s *Server) Logout(w http.ResponseWriter, r *http.Request) {
	if st := accessFrom(r.Context()); st != nil && st.actor != nil && st.actor.token != "" {
		err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
			return users.EndSession(ctx, db, st.actor.token)
		})
		if err != nil {
			s.usersUnavailable(w, err)
			return
		}
		s.sessions.drop(st.actor.token)
	}
	clearSessionCookie(w)
	w.WriteHeader(http.StatusNoContent)
}

// GetMe returns the authenticated user. expires_at is null for a static token (the generated Me type has no omitempty on
// that field).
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

// ownUser is who is signed in, for the routes about themselves. A static token has none, and gets 404.
func ownUser(w http.ResponseWriter, r *http.Request) (*identity, bool) {
	st := accessFrom(r.Context())
	if st == nil || st.actor == nil || st.actor.token == "" {
		writeProblem(w, http.StatusNotFound, apiv1.ErrorCodeNotFound, http.StatusText(http.StatusNotFound), "this token does not belong to a user", nil)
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
		return users.ChangePassword(ctx, db, me.name, current, next, me.token, s.clock())
	})
	var bad *users.InvalidError
	switch {
	case err == nil:
		s.sessions.dropUser(me.name, me.token)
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
