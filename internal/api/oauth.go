package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/api/users"
)

// Signing in with a Google or Discord account (E26-D004). It is an addition to the password, never instead of it: an
// account at the provider signs in only as the user who linked it from the console, and nothing it says, such as an
// email, creates or finds a user.
const (
	// oauthCookie ties the way back to the browser that left. It holds the state, whose row in Postgres has the rest.
	oauthCookie      = "mftiko_oauth"
	oauthCookiePath  = "/api/v1/auth/oauth"
	oauthCallTimeout = 10 * time.Second
	maxOAuthReply    = 1 << 20
)

// Why a sign-in or a link failed, in the query of the page the browser ends up on. The console has a sentence for each.
const (
	oauthDenied      = "denied"      // the person said no at the provider
	oauthExpired     = "expired"     // no such pending sign-in: too old, used, or another browser's
	oauthNotLinked   = "not_linked"  // nobody linked that account
	oauthTaken       = "taken"       // another user did
	oauthProvider    = "provider"    // the provider's answer was not usable
	oauthUnavailable = "unavailable" // Postgres is away
)

// oauthProviderSpec is what differs between providers. All of them take the authorization code grant with PKCE.
type oauthProviderSpec struct {
	id, label                  string
	secretEnv                  string
	authURL, tokenURL, userURL string
	scope                      string
	// subject and name are the members of userURL's answer that hold the account's permanent id and what its owner calls it.
	subject, name string
}

// oauthProviders is every provider, in the order the console shows them.
var oauthProviders = []oauthProviderSpec{
	{
		id: "google", label: "Google", secretEnv: EnvGoogleSecret,
		authURL:  "https://accounts.google.com/o/oauth2/v2/auth",
		tokenURL: "https://oauth2.googleapis.com/token",
		userURL:  "https://openidconnect.googleapis.com/v1/userinfo",
		scope:    "openid email", subject: "sub", name: "email",
	},
	{
		id: "discord", label: "Discord", secretEnv: EnvDiscordSecret,
		authURL:  "https://discord.com/oauth2/authorize",
		tokenURL: "https://discord.com/api/oauth2/token",
		userURL:  "https://discord.com/api/v10/users/@me",
		scope:    "identify", subject: "id", name: "username",
	},
}

// oauthClient is one provider this deployment is registered with.
type oauthClient struct {
	oauthProviderSpec
	clientID, secret string
}

// parseOAuth checks public_url and oauth of the API JSON against the client secrets. With no provider there is nothing to
// set.
func parseOAuth(publicURL string, conf map[string]configOAuth, secrets map[string]string) (string, []oauthClient, error) {
	for id := range conf {
		if !slices.ContainsFunc(oauthProviders, func(p oauthProviderSpec) bool { return p.id == id }) {
			return "", nil, fmt.Errorf("oauth: unknown provider %q", id)
		}
	}
	var out []oauthClient
	for _, p := range oauthProviders {
		c, ok := conf[p.id]
		if !ok {
			continue
		}
		if c.ClientID == "" {
			return "", nil, fmt.Errorf("oauth.%s: client_id is empty", p.id)
		}
		if secrets[p.id] == "" {
			return "", nil, fmt.Errorf("oauth.%s: the client secret is not set ($%s)", p.id, p.secretEnv)
		}
		out = append(out, oauthClient{oauthProviderSpec: p, clientID: c.ClientID, secret: secrets[p.id]})
	}
	if publicURL == "" {
		if len(out) > 0 {
			return "", nil, errors.New("public_url is required with oauth")
		}
		return "", nil, nil
	}
	u, err := url.Parse(publicURL)
	if err != nil || u.Host == "" || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil ||
		(u.Scheme != "https" && (u.Scheme != "http" || !loopback(u.Hostname()))) {
		return "", nil, errors.New("public_url must be https://host[:port], or http on localhost")
	}
	return u.Scheme + "://" + u.Host, out, nil
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func (s *Server) oauthClient(id string) (oauthClient, bool) {
	i := slices.IndexFunc(s.cfg.OAuth, func(c oauthClient) bool { return c.id == id })
	if i < 0 {
		return oauthClient{}, false
	}
	return s.cfg.OAuth[i], true
}

func (s *Server) redirectURI(c oauthClient) string {
	return s.cfg.PublicURL + oauthCookiePath + "/" + c.id + "/callback"
}

// oauthEnd sends the browser back to the console: to the settings page for a link, else to the login page.
func oauthEnd(w http.ResponseWriter, r *http.Request, c oauthClient, link bool, reason string) {
	page := "/login"
	if link {
		page = "/settings"
	}
	http.Redirect(w, r, page+"?"+url.Values{"provider": {c.id}, "error": {reason}}.Encode(), http.StatusFound)
}

func setOAuthCookie(w http.ResponseWriter, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: oauthCookie, Value: value, Path: oauthCookiePath, MaxAge: maxAge,
		HttpOnly: true, Secure: true,
		SameSite: http.SameSiteLaxMode, // Strict would not come back from the provider's site
	})
}

// StartOAuth sends the browser to the provider. With link=true it is for the user who is signed in.
func (s *Server) StartOAuth(w http.ResponseWriter, r *http.Request, provider apiv1.Provider, params apiv1.StartOAuthParams) {
	c, ok := s.oauthClient(provider)
	if !ok {
		s.notFound(w)
		return
	}
	p := users.Pending{Provider: c.id, Next: consolePath(deref(params.Next))}
	link := params.Link != nil && *params.Link
	var state string
	var err error
	if link {
		// The cookie is SameSite=Strict: another site's link to here does not carry it, so only the console can start this.
		var got credential
		got, err = s.credential(r.Context(), cookieSession(r))
		p.LinkUser = got.name
		if errors.Is(err, users.ErrNotFound) {
			http.Redirect(w, r, "/login?next=/settings", http.StatusFound)
			return
		}
	}
	if err == nil {
		err = s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
			state, p, err = users.StartOAuth(ctx, db, p, s.clock())
			return err
		})
	}
	if err != nil {
		s.log.Warn().Err(err).Msg("users")
		oauthEnd(w, r, c, link, oauthUnavailable)
		return
	}
	setOAuthCookie(w, state, 0)
	challenge := sha256.Sum256([]byte(p.Verifier))
	http.Redirect(w, r, c.authURL+"?"+url.Values{
		"response_type":         {"code"},
		"client_id":             {c.clientID},
		"redirect_uri":          {s.redirectURI(c)},
		"scope":                 {c.scope},
		"state":                 {state},
		"code_challenge":        {base64.RawURLEncoding.EncodeToString(challenge[:])},
		"code_challenge_method": {"S256"},
	}.Encode(), http.StatusFound)
}

// FinishOAuth is where the provider sends the browser back to.
func (s *Server) FinishOAuth(w http.ResponseWriter, r *http.Request, provider apiv1.Provider, params apiv1.FinishOAuthParams) {
	c, ok := s.oauthClient(provider)
	if !ok {
		s.notFound(w)
		return
	}
	p, reason := s.finishOAuth(w, r, c, params)
	setOAuthCookie(w, "", -1)
	// The status is 302 whatever happened, so the audit is told (E26-D009).
	switch {
	case reason != "":
		setAuditResult(w, reason)
		oauthEnd(w, r, c, p.LinkUser != "", reason)
	case p.LinkUser != "":
		setAuditResult(w, "linked")
		http.Redirect(w, r, "/settings?linked="+c.id, http.StatusFound)
	default:
		setAuditResult(w, "signed_in")
		http.Redirect(w, r, p.Next, http.StatusFound)
	}
}

// finishOAuth signs in or links, and returns why it did not, or "". What it returns of the pending sign-in is empty when
// there was none.
func (s *Server) finishOAuth(w http.ResponseWriter, r *http.Request, c oauthClient, params apiv1.FinishOAuthParams) (p users.Pending, reason string) {
	state := deref(params.State)
	cookie, err := r.Cookie(oauthCookie)
	if err != nil || state == "" || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(state)) != 1 {
		return p, oauthExpired
	}
	err = s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		p, err = users.FinishOAuth(ctx, db, state, s.clock())
		return err
	})
	switch {
	case errors.Is(err, users.ErrNotFound) || err == nil && p.Provider != c.id:
		return p, oauthExpired
	case err != nil:
		s.log.Warn().Err(err).Msg("users")
		return p, oauthUnavailable
	case deref(params.Error) == "access_denied":
		return p, oauthDenied
	}
	id, err := s.identify(r.Context(), c, deref(params.Code), p.Verifier)
	if err != nil {
		s.log.Warn().Err(err).Str("provider", c.id).Str("error", clip(deref(params.Error), 64)).Msg("oauth")
		return p, oauthProvider
	}
	var name string
	err = s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		if p.LinkUser != "" {
			return users.Link(ctx, db, p.LinkUser, id, s.clock())
		}
		name, err = users.ByIdentity(ctx, db, id)
		return err
	})
	if err == nil && p.LinkUser == "" {
		err = s.signIn(w, r, name)
	}
	switch {
	case err == nil:
		if st := accessFrom(r.Context()); st != nil && st.actor == nil {
			st.actor = &identity{name: p.LinkUser} // for the audit row
		}
		return p, ""
	case errors.Is(err, users.ErrNotFound):
		return p, oauthNotLinked
	case errors.Is(err, users.ErrLinked):
		return p, oauthTaken
	default:
		s.log.Warn().Err(err).Msg("users")
		return p, oauthUnavailable
	}
}

// identify trades the code for the account it stands for. The access token is used once and forgotten.
func (s *Server) identify(ctx context.Context, c oauthClient, code, verifier string) (users.Identity, error) {
	if code == "" {
		return users.Identity{}, errors.New("no code")
	}
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {s.redirectURI(c)},
		"client_id":     {c.clientID},
		"client_secret": {c.secret},
		"code_verifier": {verifier},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return users.Identity{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	reply, err := s.askProvider(req)
	if err != nil {
		return users.Identity{}, fmt.Errorf("token: %w", err)
	}
	access, _ := reply["access_token"].(string)
	if access == "" {
		return users.Identity{}, errors.New("token: no access_token")
	}
	if req, err = http.NewRequestWithContext(ctx, http.MethodGet, c.userURL, nil); err != nil {
		return users.Identity{}, err
	}
	req.Header.Set("Authorization", "Bearer "+access)
	if reply, err = s.askProvider(req); err != nil {
		return users.Identity{}, fmt.Errorf("user: %w", err)
	}
	id := users.Identity{Provider: c.id}
	id.Subject, _ = reply[c.subject].(string)
	id.Label, _ = reply[c.name].(string)
	if id.Subject == "" {
		return users.Identity{}, fmt.Errorf("user: no %s", c.subject)
	}
	if id.Label == "" {
		id.Label = id.Subject
	}
	return id, nil
}

// askProvider sends req and reads a JSON object. An error has the status and the provider's error code, not its body.
func (s *Server) askProvider(req *http.Request) (map[string]any, error) {
	req.Header.Set("Accept", "application/json")
	resp, err := s.oauthHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthReply))
	if err != nil {
		return nil, err
	}
	var out map[string]any
	jsonErr := json.Unmarshal(raw, &out)
	if resp.StatusCode != http.StatusOK {
		code, _ := out["error"].(string)
		return nil, fmt.Errorf("status %d %s", resp.StatusCode, clip(code, 64))
	}
	if jsonErr != nil {
		return nil, errors.New("not a JSON object")
	}
	return out, nil
}

// consolePath is next if it is a path of this origin, else "/". The console's safeNext has the same rules.
func consolePath(next string) string {
	if len(next) > 2048 || !strings.HasPrefix(next, "/") || strings.HasPrefix(next, "//") || strings.ContainsAny(next, "\\") ||
		strings.ContainsFunc(next, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return "/"
	}
	return next
}

// ListIdentities is the Google and Discord accounts the caller has linked.
func (s *Server) ListIdentities(w http.ResponseWriter, r *http.Request) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	var ids []users.Identity
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		ids, err = users.Identities(ctx, db, me.name)
		return err
	})
	if err != nil {
		s.usersUnavailable(w, err)
		return
	}
	out := apiv1.IdentityList{Items: []apiv1.Identity{}}
	for _, id := range ids {
		out.Items = append(out.Items, apiv1.Identity{Provider: id.Provider, Label: id.Label, LinkedAt: id.LinkedAt.UTC()})
	}
	writeJSON(w, http.StatusOK, out)
}

// UnlinkIdentity takes one of them away. It works for a provider the deployment no longer has.
func (s *Server) UnlinkIdentity(w http.ResponseWriter, r *http.Request, provider apiv1.Provider) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) error {
		return users.Unlink(ctx, db, me.name, provider)
	})
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, users.ErrNotFound):
		s.notFound(w)
	default:
		s.usersUnavailable(w, err)
	}
}
