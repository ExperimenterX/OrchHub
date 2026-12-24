package auth_test

import (
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	emailv1 "orchhub/internal/gen/emailv1"
	"orchhub/internal/platform/idtoken/idtokentest"
	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/gateway"
	"orchhub/internal/services/gateway/auth"
)

const (
	clientID = "test-client.apps.googleusercontent.com"
	feOrigin = "http://app.test"
)

// ---------------- fake Google (token endpoint) ----------------

type fakeGoogle struct {
	srv        *httptest.Server
	mu         sync.Mutex
	claims     map[string]map[string]any // code -> id_token claims
	challenges map[string]string         // code -> PKCE challenge registered at /start time (by test)
	verifierOK map[string]bool           // code -> the verifier matched the challenge
	exchanged  []url.Values
	prov       *idtokentest.Provider // signs the ID tokens and serves the JWKS
	override   map[string]string     // code -> raw id_token to return instead of a correctly signed one
}

func newFakeGoogle(t *testing.T) *fakeGoogle {
	g := &fakeGoogle{claims: map[string]map[string]any{}, challenges: map[string]string{}, verifierOK: map[string]bool{},
		prov: idtokentest.New(t), override: map[string]string{}}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		g.mu.Lock()
		defer g.mu.Unlock()
		g.exchanged = append(g.exchanged, r.PostForm)
		code := r.PostForm.Get("code")
		c, ok := g.claims[code]
		if !ok || r.PostForm.Get("client_id") != clientID && r.Header.Get("Authorization") == "" {
			http.Error(w, `{"error":"invalid_grant"}`, 400)
			return
		}
		h := sha256.Sum256([]byte(r.PostForm.Get("code_verifier")))
		g.verifierOK[code] = base64.RawURLEncoding.EncodeToString(h[:]) == g.challenges[code]
		idt := g.prov.Sign(c)
		if o, ok := g.override[code]; ok {
			idt = o
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"access_token": "at", "token_type": "Bearer", "expires_in": 3600, "id_token": idt})
	}))
	t.Cleanup(g.srv.Close)
	return g
}

// ---------------- fake email service ----------------

type fakeEmail struct {
	emailv1.EmailIntegrationServiceClient
	mu          sync.Mutex
	scopesOK    bool
	saved       []*emailv1.SaveAccountRequest
	exchanged   []string
	devDisabled bool
	authURLFail bool
	saveErr     error
}

func (f *fakeEmail) GetProviderConfig(context.Context, *emailv1.GetProviderConfigRequest, ...grpc.CallOption) (*emailv1.ProviderConfig, error) {
	return &emailv1.ProviderConfig{Provider: "fake", DevAccountsEnabled: !f.devDisabled, OauthConfigured: true}, nil
}
func (f *fakeEmail) GetAuthorizationURL(_ context.Context, in *emailv1.GetAuthorizationURLRequest, _ ...grpc.CallOption) (*emailv1.GetAuthorizationURLResponse, error) {
	if f.authURLFail {
		return nil, status.Error(codes.FailedPrecondition, "not configured")
	}
	return &emailv1.GetAuthorizationURLResponse{Url: "https://accounts.example/gmail?scope=gmail.readonly&state=" + url.QueryEscape(in.State)}, nil
}
func (f *fakeEmail) ExchangeAuthorizationCode(_ context.Context, in *emailv1.ExchangeAuthorizationCodeRequest, _ ...grpc.CallOption) (*emailv1.ExchangeAuthorizationCodeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exchanged = append(f.exchanged, in.Code)
	return &emailv1.ExchangeAuthorizationCodeResponse{GrantId: "grant-" + in.Code, Email: "me@gmail.com", RequiredScopesGranted: f.scopesOK}, nil
}
func (f *fakeEmail) SaveAccount(_ context.Context, in *emailv1.SaveAccountRequest, _ ...grpc.CallOption) (*emailv1.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.saveErr != nil {
		return nil, f.saveErr
	}
	f.saved = append(f.saved, in)
	return &emailv1.Account{Id: uuid.NewString(), Email: "me@gmail.com", Status: "active"}, nil
}
func (f *fakeEmail) ConnectDevAccount(_ context.Context, in *emailv1.ConnectDevAccountRequest, _ ...grpc.CallOption) (*emailv1.Account, error) {
	if f.devDisabled {
		return nil, status.Error(codes.FailedPrecondition, "dev accounts disabled")
	}
	return &emailv1.Account{Id: uuid.NewString(), Email: in.Email, Status: "active"}, nil
}

// ---------------- harness ----------------

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	svc   *auth.Service
	srv   *httptest.Server
	g     *fakeGoogle
	email *fakeEmail
	now   time.Time
	mu    sync.Mutex
}

func newEnv(t *testing.T, mutate ...func(*auth.Config)) *env {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	e := &env{t: t, pool: pool, g: newFakeGoogle(t), email: &fakeEmail{scopesOK: true}, now: time.Now().UTC()}
	cfg := auth.Config{DevAuth: true, PublicURL: "http://gw.test", FrontendOrigin: feOrigin, GoogleClientID: clientID, GoogleClientSecret: "secret",
		GoogleAuthURL: "https://accounts.google.test/auth", GoogleTokenURL: e.g.srv.URL + "/token", GoogleIssuer: "https://accounts.google.com", GoogleJWKSURL: e.g.prov.URL(),
		SessionTTL: 24 * time.Hour, SessionIdle: 2 * time.Hour}
	for _, m := range mutate {
		m(&cfg)
	}
	e.svc = &auth.Service{Cfg: cfg, Pool: pool, Email: e.email, Now: func() time.Time { e.mu.Lock(); defer e.mu.Unlock(); return e.now }}
	mux := http.NewServeMux()
	e.svc.Routes(mux)
	e.srv = httptest.NewServer(e.svc.Middleware(mux))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *env) advance(d time.Duration) { e.mu.Lock(); e.now = e.now.Add(d); e.mu.Unlock() }

type client struct {
	e       *env
	cookies map[string]string
}

func (e *env) client() *client { return &client{e: e, cookies: map[string]string{}} }

func (c *client) do(method, path string, body string) *http.Response {
	c.e.t.Helper()
	req, _ := http.NewRequest(method, c.e.srv.URL+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	var parts []string
	for k, v := range c.cookies {
		parts = append(parts, k+"="+v)
	}
	if len(parts) > 0 {
		req.Header.Set("Cookie", strings.Join(parts, "; "))
	}
	hc := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := hc.Do(req)
	if err != nil {
		c.e.t.Fatal(err)
	}
	for _, ck := range resp.Cookies() {
		if ck.MaxAge < 0 || ck.Value == "" {
			delete(c.cookies, ck.Name)
		} else {
			c.cookies[ck.Name] = ck.Value
		}
	}
	return resp
}

func (c *client) hasSession() bool { _, ok := c.cookies[auth.CookieName]; return ok }

func (c *client) me() int { // authenticated probe: dev-connect needs a session
	return c.do("POST", "/auth/dev-connect", `{"email":"x@y.z"}`).StatusCode
}

// startLogin runs /auth/google/start and registers the code the fake Google will accept; returns (state, nonce, scope).
type oidcStart struct {
	state, nonce, scope, method, challenge, redirect string
}

func (c *client) startLogin() oidcStart {
	c.e.t.Helper()
	resp := c.do("GET", "/auth/google/start", "")
	if resp.StatusCode != 302 {
		c.e.t.Fatalf("start: %d", resp.StatusCode)
	}
	u, _ := url.Parse(resp.Header.Get("Location"))
	q := u.Query()
	return oidcStart{state: q.Get("state"), nonce: q.Get("nonce"), scope: q.Get("scope"), method: q.Get("code_challenge_method"), challenge: q.Get("code_challenge"), redirect: q.Get("redirect_uri")}
}

func (e *env) code(s oidcStart, mutate func(map[string]any)) string {
	code := "code-" + uuid.NewString()
	claims := map[string]any{"iss": "https://accounts.google.com", "aud": clientID, "sub": "sub-1", "exp": time.Now().Add(time.Hour).Unix(),
		"nonce": s.nonce, "email": "Ada@Example.com", "email_verified": true, "name": "Ada Lovelace", "picture": "https://pics/ada.png"}
	if mutate != nil {
		mutate(claims)
	}
	e.g.mu.Lock()
	e.g.claims[code] = claims
	e.g.challenges[code] = s.challenge
	e.g.mu.Unlock()
	return code
}

func (c *client) callback(state, code string) *http.Response {
	return c.do("GET", "/auth/google/callback?state="+url.QueryEscape(state)+"&code="+url.QueryEscape(code), "")
}

func location(r *http.Response) string { return r.Header.Get("Location") }

// ---------------- Google sign-in (OIDC) ----------------

func TestOIDCLoginSuccessCreatesUserIdentityAndSession(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	s := c.startLogin()
	if s.scope != "openid email profile" {
		t.Fatalf("sign-in must request identity scopes ONLY, got %q", s.scope)
	}
	if strings.Contains(s.scope, "gmail") || strings.Contains(s.scope, "mail.google") {
		t.Fatal("no mailbox scope may be requested at sign-in")
	}
	if s.method != "S256" || s.challenge == "" || s.nonce == "" || s.state == "" {
		t.Fatalf("PKCE/nonce/state required: %+v", s)
	}
	if s.redirect != "http://gw.test/auth/google/callback" {
		t.Fatalf("redirect uri: %s", s.redirect)
	}
	code := e.code(s, nil)
	resp := c.callback(s.state, code)
	if resp.StatusCode != 302 || location(resp) != feOrigin+"/" {
		t.Fatalf("callback: %d %s", resp.StatusCode, location(resp))
	}
	if !e.g.verifierOK[code] {
		t.Fatal("the PKCE code_verifier must match the challenge sent at /start")
	}
	if !c.hasSession() {
		t.Fatal("a session cookie must be issued")
	}
	var email, name, pic string
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*), max(email), max(display_name), max(picture_url) FROM users`).Scan(&n, &email, &name, &pic); err != nil {
		t.Fatal(err)
	}
	if n != 1 || email != "ada@example.com" || name != "Ada Lovelace" || pic == "" {
		t.Fatalf("user: %d %q %q %q", n, email, name, pic)
	}
	var ids int
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM oauth_identities WHERE provider='google' AND subject='sub-1' AND email_verified`).Scan(&ids)
	if ids != 1 {
		t.Fatalf("identity rows: %d", ids)
	}
}

func TestOIDCReturningUserAndEmailLinking(t *testing.T) {
	e := newEnv(t)
	login := func(sub, email string) {
		c := e.client()
		s := c.startLogin()
		code := e.code(s, func(m map[string]any) { m["sub"], m["email"] = sub, email })
		if r := c.callback(s.state, code); location(r) != feOrigin+"/" {
			t.Fatalf("login failed: %s", location(r))
		}
	}
	login("sub-1", "ada@example.com")
	login("sub-1", "ada@example.com") // returning identity
	var users, ids int
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM users`).Scan(&users)
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM oauth_identities`).Scan(&ids)
	if users != 1 || ids != 1 {
		t.Fatalf("returning user must not duplicate: users=%d identities=%d", users, ids)
	}
	login("sub-2", "ADA@example.com") // new subject, same verified email -> same user, linked identity
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM users`).Scan(&users)
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM oauth_identities`).Scan(&ids)
	if users != 1 || ids != 2 {
		t.Fatalf("same email links to the existing user: users=%d identities=%d", users, ids)
	}
	login("sub-3", "grace@example.com")
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM users`).Scan(&users)
	if users != 2 {
		t.Fatalf("new email => new user: %d", users)
	}
}

func TestOIDCRejectsBadStateNonceAndClaims(t *testing.T) {
	e := newEnv(t)
	type tc struct {
		name   string
		mutate func(map[string]any)
		state  string // "" = use the real one
		want   string
	}
	for _, c := range []tc{
		{"wrong state", nil, "forged-state", "invalid_state"},
		{"wrong nonce", func(m map[string]any) { m["nonce"] = "other" }, "", "invalid_id_token"},
		{"unverified email", func(m map[string]any) { m["email_verified"] = false }, "", "invalid_id_token"},
		{"expired token", func(m map[string]any) { m["exp"] = time.Now().Add(-10 * time.Minute).Unix() }, "", "invalid_id_token"},
		{"wrong audience", func(m map[string]any) { m["aud"] = "someone-else" }, "", "invalid_id_token"},
		{"wrong issuer", func(m map[string]any) { m["iss"] = "https://evil.example" }, "", "invalid_id_token"},
		{"missing subject", func(m map[string]any) { m["sub"] = "" }, "", "invalid_id_token"},
		{"email_verified absent", func(m map[string]any) { delete(m, "email_verified") }, "", "invalid_id_token"},
		{"nonce absent", func(m map[string]any) { delete(m, "nonce") }, "", "invalid_id_token"},
	} {
		cl := e.client()
		s := cl.startLogin()
		code := e.code(s, c.mutate)
		state := s.state
		if c.state != "" {
			state = c.state
		}
		resp := cl.callback(state, code)
		if resp.StatusCode != 302 || !strings.Contains(location(resp), "/login?auth_error="+c.want) {
			t.Errorf("%s: got %d %s", c.name, resp.StatusCode, location(resp))
		}
		if cl.hasSession() {
			t.Errorf("%s: no session may be created", c.name)
		}
	}
	var n int
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM users`).Scan(&n)
	if n != 0 {
		t.Fatalf("rejected logins must not create users, got %d", n)
	}
	// callback without ever starting (no state cookie)
	cl := e.client()
	if r := cl.callback("x", "y"); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("missing state cookie: %s", location(r))
	}
	// a replayed state cookie from another browser cannot be used without the cookie
	cl2 := e.client()
	s := cl2.startLogin()
	code := e.code(s, nil)
	if r := e.client().callback(s.state, code); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("state without its cookie must fail: %s", location(r))
	}
}

func TestGoogleNotConfiguredReturns501(t *testing.T) {
	e := newEnv(t, func(c *auth.Config) {
		c.GoogleClientID, c.GoogleClientSecret = "REPLACE_ME_GOOGLE_CLIENT_ID", "REPLACE_ME_GOOGLE_CLIENT_SECRET"
	})
	resp := e.client().do("GET", "/auth/google/start", "")
	if resp.StatusCode != 501 {
		t.Fatalf("placeholder credentials => 501, got %d", resp.StatusCode)
	}
	var cfg map[string]any
	r := e.client().do("GET", "/auth/config", "")
	json.NewDecoder(r.Body).Decode(&cfg)
	if cfg["googleConfigured"] != false || cfg["devAuth"] != true || cfg["gmailProvider"] != "fake" || cfg["devAccounts"] != true {
		t.Fatalf("auth config: %v", cfg)
	}
}

// ---------------- sessions ----------------

func devLogin(t *testing.T, e *env, email string) *client {
	c := e.client()
	if r := c.do("POST", "/auth/dev-login", `{"email":"`+email+`"}`); r.StatusCode != 200 {
		t.Fatalf("dev-login %d", r.StatusCode)
	}
	return c
}

func TestSessionStoresOnlyAHashAndCookieFlags(t *testing.T) {
	e := newEnv(t, func(c *auth.Config) { c.Secure = true })
	c := e.client()
	resp := c.do("POST", "/auth/dev-login", `{"email":"a@example.com"}`)
	var ck *http.Cookie
	for _, x := range resp.Cookies() {
		if x.Name == auth.CookieName {
			ck = x
		}
	}
	if ck == nil || !ck.HttpOnly || !ck.Secure || ck.SameSite != http.SameSiteLaxMode || len(ck.Value) < 40 {
		t.Fatalf("cookie must be opaque, HttpOnly, SameSite=Lax and Secure on https: %+v", ck)
	}
	var stored []byte
	e.pool.QueryRow(context.Background(), `SELECT token_hash FROM sessions`).Scan(&stored)
	sum := sha256.Sum256([]byte(ck.Value))
	if string(stored) != string(sum[:]) || strings.Contains(string(stored), ck.Value) {
		t.Fatal("only sha256(token) may be stored")
	}
}

func TestSessionLifecycleRevokeIdleAndAbsoluteExpiry(t *testing.T) {
	e := newEnv(t) // idle 2h, absolute 24h
	c := devLogin(t, e, "a@example.com")
	if c.me() != 501 && c.me() != 200 { // authenticated: dev-connect reaches the (fake) email service
		t.Fatal("session should authenticate")
	}
	// logout revokes server-side: the old cookie stops working even if the browser kept it
	old := map[string]string{auth.CookieName: c.cookies[auth.CookieName]}
	if r := c.do("POST", "/auth/logout", ""); r.StatusCode != 200 {
		t.Fatal(r.StatusCode)
	}
	replay := &client{e: e, cookies: old}
	if replay.me() != 401 {
		t.Fatal("a revoked session cookie must not authenticate")
	}

	// idle timeout, with activity keeping the session alive
	c2 := devLogin(t, e, "b@example.com")
	e.advance(90 * time.Minute)
	if c2.me() == 401 {
		t.Fatal("within idle window")
	}
	e.advance(90 * time.Minute) // 3h since login but only 90m since last activity
	if c2.me() == 401 {
		t.Fatal("activity must slide the idle window")
	}
	e.advance(3 * time.Hour) // idle > 2h
	if c2.me() != 401 {
		t.Fatal("idle session must expire")
	}

	// absolute lifetime (24h) regardless of activity: stay active every 110 minutes
	c3 := devLogin(t, e, "c@example.com")
	for i := 0; i < 12; i++ { // 22h: still inside the absolute lifetime and active
		e.advance(110 * time.Minute)
		if c3.me() == 401 {
			t.Fatalf("session must stay valid while active and inside its absolute lifetime (step %d)", i)
		}
	}
	e.advance(110 * time.Minute) // 23h40m
	e.advance(30 * time.Minute)  // past 24h, although the session was active 30 minutes ago
	if c3.me() != 401 {
		t.Fatal("session must end at its absolute lifetime even when active")
	}
}

func TestAuthenticateRejectsUnknownAndMissingCookies(t *testing.T) {
	e := newEnv(t)
	c := &client{e: e, cookies: map[string]string{auth.CookieName: "forged-token"}}
	if c.me() != 401 {
		t.Fatal("forged token")
	}
	if e.client().me() != 401 {
		t.Fatal("no cookie")
	}
	u := devLogin(t, e, "gone@example.com")
	var id uuid.UUID
	e.pool.QueryRow(context.Background(), `SELECT id FROM users`).Scan(&id)
	if err := e.svc.EraseUser(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if u.me() != 401 {
		t.Fatal("deleted user's session must be invalid")
	}
}

func TestDevRoutesOnlyWhenEnabled(t *testing.T) {
	e := newEnv(t, func(c *auth.Config) { c.DevAuth = false })
	if r := e.client().do("POST", "/auth/dev-login", `{"email":"a@example.com"}`); r.StatusCode != 404 && r.StatusCode != 405 {
		t.Fatalf("dev-login must not exist without DEV_AUTH: %d", r.StatusCode)
	}
}

func TestDevConnectMapsProviderCapability(t *testing.T) {
	e := newEnv(t)
	c := devLogin(t, e, "a@example.com")
	if r := c.do("POST", "/auth/dev-connect", `{"email":"me@gmail.com"}`); r.StatusCode != 200 {
		t.Fatalf("dev connect: %d", r.StatusCode)
	}
	e.email.devDisabled = true
	if r := c.do("POST", "/auth/dev-connect", `{"email":"me@gmail.com"}`); r.StatusCode != 501 {
		t.Fatalf("dev accounts disabled => 501, got %d", r.StatusCode)
	}
}

// ---------------- Gmail read authorization (separate from login) ----------------

func TestGmailFlowRequiresSessionAndBindsStateToIt(t *testing.T) {
	e := newEnv(t)
	orch := uuid.NewString()
	if r := e.client().do("GET", "/auth/gmail/start?orchestrator="+orch, ""); r.StatusCode != 401 {
		t.Fatalf("anonymous gmail start must be refused, got %d", r.StatusCode)
	}
	a := devLogin(t, e, "a@example.com")
	resp := a.do("GET", "/auth/gmail/start?orchestrator="+orch, "")
	if resp.StatusCode != 302 || !strings.Contains(location(resp), "scope=gmail.readonly") {
		t.Fatalf("start: %d %s", resp.StatusCode, location(resp))
	}
	u, _ := url.Parse(location(resp))
	state := u.Query().Get("state")
	if len(state) < 20 {
		t.Fatalf("state: %q", state)
	}
	var stored []byte
	e.pool.QueryRow(context.Background(), `SELECT state_hash FROM oauth_states`).Scan(&stored)
	if strings.Contains(string(stored), state) {
		t.Fatal("only the state hash is stored")
	}

	// another signed-in user (different session) cannot complete A's flow
	b := devLogin(t, e, "b@example.com")
	if r := b.do("GET", "/auth/gmail/callback?code=c&state="+url.QueryEscape(state), ""); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("state is bound to the starting session: %s", location(r))
	}
	if len(e.email.saved) != 0 {
		t.Fatal("nothing may be saved for a foreign session")
	}

	// but B's failed attempt must not burn A's state? (it was consumed only if it matched A's session)
	r := a.do("GET", "/auth/gmail/callback?code=abc&state="+url.QueryEscape(state), "")
	if r.StatusCode != 302 || location(r) != feOrigin+"/o/"+orch+"/onboarding?connected=1" {
		t.Fatalf("callback: %d %s", r.StatusCode, location(r))
	}
	var aid uuid.UUID
	e.pool.QueryRow(context.Background(), `SELECT id FROM users WHERE email='a@example.com'`).Scan(&aid)
	if len(e.email.saved) != 1 || e.email.saved[0].UserId != aid.String() || e.email.saved[0].GrantId != "grant-abc" {
		t.Fatalf("SaveAccount must use the SESSION user and the grant: %+v", e.email.saved)
	}
	// one-time state
	if r := a.do("GET", "/auth/gmail/callback?code=abc&state="+url.QueryEscape(state), ""); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("state is single use: %s", location(r))
	}
	if len(e.email.saved) != 1 {
		t.Fatal("replay saved again")
	}
}

func TestGmailFlowFailureModes(t *testing.T) {
	e := newEnv(t)
	orch := uuid.NewString()
	a := devLogin(t, e, "a@example.com")
	start := func() string {
		resp := a.do("GET", "/auth/gmail/start?orchestrator="+orch, "")
		u, _ := url.Parse(location(resp))
		return u.Query().Get("state")
	}
	// scope not granted
	e.email.scopesOK = false
	if r := a.do("GET", "/auth/gmail/callback?code=x&state="+url.QueryEscape(start()), ""); !strings.Contains(location(r), "auth_error=gmail_scope_not_granted") {
		t.Fatalf("%s", location(r))
	}
	if len(e.email.saved) != 0 {
		t.Fatal("must refuse when gmail.readonly was not granted")
	}
	e.email.scopesOK = true
	// user denied consent at Google
	if r := a.do("GET", "/auth/gmail/callback?error=access_denied&state="+url.QueryEscape(start()), ""); !strings.Contains(location(r), "auth_error=access_denied") {
		t.Fatalf("%s", location(r))
	}
	// expired state
	st := start()
	e.advance(11 * time.Minute)
	if r := a.do("GET", "/auth/gmail/callback?code=x&state="+url.QueryEscape(st), ""); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("expired state: %s", location(r))
	}
	// no session at callback -> sign in first
	if r := e.client().do("GET", "/auth/gmail/callback?code=x&state=whatever", ""); !strings.Contains(location(r), "/login?auth_error=session_required") {
		t.Fatalf("%s", location(r))
	}
	// malformed orchestrator id
	if r := a.do("GET", "/auth/gmail/start?orchestrator=../../etc", ""); r.StatusCode != 400 {
		t.Fatalf("bad orchestrator id: %d", r.StatusCode)
	}
	// email service without OAuth credentials
	e.email.authURLFail = true
	if r := a.do("GET", "/auth/gmail/start", ""); r.StatusCode != 501 {
		t.Fatalf("unconfigured gmail oauth => 501, got %d", r.StatusCode)
	}
	// without an orchestrator the user returns to the integrations page
	e.email.authURLFail = false
	resp := a.do("GET", "/auth/gmail/start", "")
	u, _ := url.Parse(location(resp))
	if r := a.do("GET", "/auth/gmail/callback?code=z&state="+url.QueryEscape(u.Query().Get("state")), ""); location(r) != feOrigin+"/integrations?connected=1" {
		t.Fatalf("%s", location(r))
	}
}

func TestGmailAuthorizationNeverCreatesALogin(t *testing.T) {
	e := newEnv(t)
	// the gmail callback with no session never creates users or sessions
	c := e.client()
	c.do("GET", "/auth/gmail/callback?code=x&state=s", "")
	var users, sessions int
	e.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM users), (SELECT count(*) FROM sessions)`).Scan(&users, &sessions)
	if users != 0 || sessions != 0 || c.hasSession() {
		t.Fatalf("mailbox authorization must not log anyone in: users=%d sessions=%d", users, sessions)
	}
}

func TestEraseUserQueuesDeletionEventAndRemovesIdentityData(t *testing.T) {
	e := newEnv(t)
	c := devLogin(t, e, "a@example.com")
	var id uuid.UUID
	e.pool.QueryRow(context.Background(), `SELECT id FROM users`).Scan(&id)
	e.pool.Exec(context.Background(), `INSERT INTO notifications(user_id, topic) VALUES($1,'x')`, id)
	if err := e.svc.EraseUser(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	var u, s, n, o int
	var topic string
	e.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM users), (SELECT count(*) FROM sessions), (SELECT count(*) FROM notifications),
		(SELECT count(*) FROM outbox WHERE key=$1), COALESCE((SELECT max(topic) FROM outbox),'')`, id.String()).Scan(&u, &s, &n, &o, &topic)
	if u != 0 || s != 0 || n != 0 || o != 1 || topic != "orchhub.gateway.v1" {
		t.Fatalf("users=%d sessions=%d notifications=%d outbox=%d topic=%q", u, s, n, o, topic)
	}
	_ = c
}

// signed with a key Google does not publish (claims all valid) / alg=none / HS256 confusion: the signature check
// must reject each one and nothing is created.
func TestOIDCRejectsForgedSignatures(t *testing.T) {
	e := newEnv(t)
	foreign := idtokentest.ForeignKey()
	forge := func(hdr map[string]any, key *rsa.PrivateKey) func(map[string]any) string {
		return func(c map[string]any) string { return idtokentest.SignWith(key, hdr, c) }
	}
	for name, f := range map[string]func(map[string]any) string{
		"foreign key, known kid": forge(map[string]any{"alg": "RS256", "kid": "k1"}, foreign),
		"alg none":               forge(map[string]any{"alg": "none", "kid": "k1"}, nil),
		"alg HS256":              forge(map[string]any{"alg": "HS256", "kid": "k1"}, foreign),
		"unknown kid":            forge(map[string]any{"alg": "RS256", "kid": "evil"}, foreign),
	} {
		cl := e.client()
		s := cl.startLogin()
		code := e.code(s, nil)
		e.g.mu.Lock()
		claims := e.g.claims[code]
		e.g.override[code] = f(claims)
		e.g.mu.Unlock()
		resp := cl.callback(s.state, code)
		if !strings.Contains(location(resp), "auth_error=invalid_id_token") || cl.hasSession() {
			t.Errorf("%s: got %s (session=%v)", name, location(resp), cl.hasSession())
		}
	}
	var n int
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM users`).Scan(&n)
	if n != 0 {
		t.Fatalf("forged tokens must not create users, got %d", n)
	}
}

// The login state is a one-time server-side record: replaying a successful callback (even with the cookie and a
// fresh code) is refused, and an expired attempt is refused.
func TestOIDCStateIsOneTimeAndExpires(t *testing.T) {
	e := newEnv(t)
	cl := e.client()
	s := cl.startLogin()
	if r := cl.callback(s.state, e.code(s, nil)); strings.Contains(location(r), "auth_error") || !cl.hasSession() {
		t.Fatalf("first callback must succeed: %s", location(r))
	}
	// replay with the very same state value and cookie jar kept by a hostile client
	replay := e.client()
	replay.cookies["orchhub_oidc"] = s.state
	if r := replay.callback(s.state, e.code(s, nil)); !strings.Contains(location(r), "auth_error=invalid_state") || replay.hasSession() {
		t.Fatalf("replayed state must be refused: %s", location(r))
	}
	// expiry: the attempt is older than the state TTL
	cl2 := e.client()
	s2 := cl2.startLogin()
	code := e.code(s2, nil)
	e.advance(11 * time.Minute)
	if r := cl2.callback(s2.state, code); !strings.Contains(location(r), "auth_error=invalid_state") {
		t.Fatalf("expired attempt must be refused: %s", location(r))
	}
	// the stored record holds the nonce/verifier server-side; the cookie value is only the opaque state
	cl3 := e.client()
	s3 := cl3.startLogin()
	if cl3.cookies["orchhub_oidc"] != s3.state {
		t.Fatalf("cookie must carry only the state")
	}
}

// Google granted no refresh token (no offline access): the email service refuses the account and the user is told to
// reconnect, instead of landing on a "connected" mailbox that dies within the hour.
func TestGmailCallbackReportsMissingRefreshToken(t *testing.T) {
	e := newEnv(t)
	a := devLogin(t, e, "a@example.com")
	e.email.saveErr = status.Error(codes.FailedPrecondition, "no refresh token")
	resp := a.do("GET", "/auth/gmail/start", "")
	u, _ := url.Parse(location(resp))
	r := a.do("GET", "/auth/gmail/callback?code=z&state="+url.QueryEscape(u.Query().Get("state")), "")
	if !strings.Contains(location(r), "auth_error=refresh_token_missing") || strings.Contains(location(r), "connected=1") {
		t.Fatalf("%s", location(r))
	}
}
