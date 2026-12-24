package email

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/idtoken/idtokentest"
	"orchhub/internal/services/email/crypto"
	"orchhub/internal/services/email/gmail"
)

// ---- helpers ----

type fakeTokenEndpoint struct {
	srv   *httptest.Server
	hits  atomic.Int32
	mu    sync.Mutex
	want  string // expected refresh token
	reply func() (int, map[string]any)
	delay time.Duration
}

func newTokenEndpoint(t *testing.T) *fakeTokenEndpoint {
	e := &fakeTokenEndpoint{}
	e.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		e.hits.Add(1)
		if e.delay > 0 {
			time.Sleep(e.delay)
		}
		e.mu.Lock()
		want, reply := e.want, e.reply
		e.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Form.Get("grant_type") != "refresh_token" || (want != "" && r.Form.Get("refresh_token") != want) {
			w.WriteHeader(400)
			w.Write([]byte(`{"error":"invalid_grant"}`))
			return
		}
		code, body := reply()
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(e.srv.Close)
	return e
}

func (e *fakeTokenEndpoint) set(want string, reply func() (int, map[string]any)) {
	e.mu.Lock()
	e.want, e.reply = want, reply
	e.mu.Unlock()
}

func ok(access, refresh string) func() (int, map[string]any) {
	return func() (int, map[string]any) {
		m := map[string]any{"access_token": access, "token_type": "Bearer", "expires_in": 3600}
		if refresh != "" {
			m["refresh_token"] = refresh
		}
		return 200, m
	}
}

// gmailStub answers GET /profile and records the bearer tokens it saw.
type gmailStub struct {
	srv *httptest.Server
	mu  sync.Mutex
	got []string
	bad []string // non-GET requests
}

func newGmailStub(t *testing.T) *gmailStub {
	g := &gmailStub{}
	g.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		g.got = append(g.got, r.Header.Get("Authorization"))
		if r.Method != http.MethodGet {
			g.bad = append(g.bad, r.Method+" "+r.URL.Path)
		}
		g.mu.Unlock()
		w.Write([]byte(`{"emailAddress":"me@example.com","historyId":"1"}`))
	}))
	t.Cleanup(g.srv.Close)
	return g
}

func (f *fixture) storeCreds(t *testing.T, box *crypto.Box, access, refresh string, expiry time.Time) {
	t.Helper()
	encA, _ := box.Seal([]byte(access))
	var encR []byte
	if refresh != "" {
		encR, _ = box.Seal([]byte(refresh))
	}
	if _, err := f.pool.Exec(f.ctx, `INSERT INTO oauth_credentials(account_id,user_id,enc_access,enc_refresh,token_expiry,key_version) VALUES($1,$2,$3,$4,$5,$6)
		ON CONFLICT (account_id) DO UPDATE SET enc_access=EXCLUDED.enc_access, enc_refresh=EXCLUDED.enc_refresh, token_expiry=EXCLUDED.token_expiry, key_version=EXCLUDED.key_version`,
		f.acc.id, f.user, encA, encR, expiry, box.Version()); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) googleFactory(box *crypto.Box, tokenURL string) *gmail.GoogleFactory {
	return &gmail.GoogleFactory{Pool: f.pool, Box: box, Conf: gmail.OAuthConfig("id", "secret", "http://x/cb", "", tokenURL)}
}

func profile(ctx context.Context, fac *gmail.GoogleFactory, id uuid.UUID, base string) error {
	c, err := fac.ForAccount(ctx, id)
	if err != nil {
		return err
	}
	c.(*gmail.Google).Base = base
	_, _, err = c.Profile(ctx)
	return err
}

func (f *fixture) creds(t *testing.T, box *crypto.Box) (access, refresh string, ver int, exp time.Time, encA, encR []byte) {
	t.Helper()
	if err := f.pool.QueryRow(f.ctx, `SELECT enc_access, enc_refresh, key_version, token_expiry FROM oauth_credentials WHERE account_id=$1`, f.acc.id).
		Scan(&encA, &encR, &ver, &exp); err != nil {
		t.Fatal(err)
	}
	if a, err := box.Open(encA); err == nil {
		access = string(a)
	}
	if r, err := box.Open(encR); err == nil {
		refresh = string(r)
	}
	return
}

// ---- refresh-token rotation, persistence, single flight ----

func TestRefreshRotationIsPersistedEncryptedAndAtomic(t *testing.T) {
	f := newFixture(t, "google")
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	fac := f.googleFactory(f.s.box, tok.srv.URL)
	f.storeCreds(t, f.s.box, "A1", "R1", time.Now().Add(-time.Hour)) // expired access token

	// Google rotates the refresh token on this refresh
	tok.set("R1", ok("A2", "R2"))
	if err := profile(f.ctx, fac, f.acc.id, gm.srv.URL); err != nil {
		t.Fatal(err)
	}
	if gm.got[0] != "Bearer A2" {
		t.Fatalf("the refreshed access token must be used: %v", gm.got)
	}
	a, r, ver, exp, encA, encR := f.creds(t, f.s.box)
	if a != "A2" || r != "R2" {
		t.Fatalf("rotated tokens must be stored: access=%q refresh=%q", a, r)
	}
	if ver != f.s.box.Version() || !exp.After(time.Now().Add(30*time.Minute)) {
		t.Fatalf("key_version=%d expiry=%v", ver, exp)
	}
	for _, p := range []string{"A2", "R2", "R1"} {
		if strings.Contains(string(encA), p) || strings.Contains(string(encR), p) {
			t.Fatalf("plaintext %s found in storage", p)
		}
	}
	// a still-valid token is reused: no further refresh
	if err := profile(f.ctx, fac, f.acc.id, gm.srv.URL); err != nil || tok.hits.Load() != 1 {
		t.Fatalf("valid token must be reused (hits=%d, err=%v)", tok.hits.Load(), err)
	}
	// the NEW refresh token is what the next refresh uses; Google does not rotate this time -> R2 is kept
	f.pool.Exec(f.ctx, `UPDATE oauth_credentials SET token_expiry=now()-interval '1 hour' WHERE account_id=$1`, f.acc.id)
	tok.set("R2", ok("A3", ""))
	if err := profile(f.ctx, fac, f.acc.id, gm.srv.URL); err != nil {
		t.Fatalf("second refresh must use the rotated refresh token: %v", err)
	}
	if a, r, _, _, _, _ := f.creds(t, f.s.box); a != "A3" || r != "R2" {
		t.Fatalf("refresh token must be kept when not rotated: %q %q", a, r)
	}
	if len(gm.bad) != 0 {
		t.Fatalf("only GET requests are allowed: %v", gm.bad)
	}
}

func TestConcurrentRefreshesAreSingleFlight(t *testing.T) {
	f := newFixture(t, "google")
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	tok.delay = 80 * time.Millisecond
	tok.set("R1", ok("A2", "R2")) // a second refresh with R1 would be refused (rotation): proves nobody refreshes twice
	f.storeCreds(t, f.s.box, "A1", "R1", time.Now().Add(-time.Hour))
	fac := f.googleFactory(f.s.box, tok.srv.URL)

	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); errs <- profile(f.ctx, fac, f.acc.id, gm.srv.URL) }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n := tok.hits.Load(); n != 1 {
		t.Fatalf("12 concurrent callers must trigger exactly one refresh, got %d", n)
	}
	if _, r, _, _, _, _ := f.creds(t, f.s.box); r != "R2" {
		t.Fatalf("stored refresh token = %q", r)
	}
	// a second replica (another factory over the same database) also reuses the stored token
	fac2 := f.googleFactory(f.s.box, tok.srv.URL)
	if err := profile(f.ctx, fac2, f.acc.id, gm.srv.URL); err != nil || tok.hits.Load() != 1 {
		t.Fatalf("second replica must reuse the refreshed token (hits=%d, err=%v)", tok.hits.Load(), err)
	}
}

// ---- revoked / expired authorization, missing refresh token ----

func TestRevokedRefreshTokenExpiresAccountAndAnnounces(t *testing.T) {
	f := newFixture(t, "google")
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	f.storeCreds(t, f.s.box, "A1", "R1", time.Now().Add(-time.Hour))
	tok.set("R1", func() (int, map[string]any) { return 400, map[string]any{"error": "invalid_grant", "error_description": "Token has been expired or revoked."} })
	fac := f.googleFactory(f.s.box, tok.srv.URL)

	err := profile(f.ctx, fac, f.acc.id, gm.srv.URL)
	if !errors.Is(err, gmail.ErrAuth) {
		t.Fatalf("invalid_grant must surface as ErrAuth, got %v", err)
	}
	if len(gm.got) != 0 {
		t.Fatal("Gmail must not be called without a valid token")
	}
	if e := f.s.mapProviderErr(f.ctx, f.acc.id, err); status.Code(e) != codes.FailedPrecondition {
		t.Fatalf("%v", e)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM connected_accounts WHERE id=$1`, f.acc.id).Scan(&st)
	if st != "expired" {
		t.Fatalf("account must be expired, is %s", st)
	}
	found := false
	for _, env := range f.outbox() {
		if m, ok := events.Payload(env).(*eventsv1.AccountStatusChanged); ok && m.Status == "expired" && m.AccountId == f.acc.id.String() {
			found = true
		}
	}
	if !found {
		t.Fatal("AccountStatusChanged{expired} must be emitted so the orchestrator moves to needs_reauth")
	}
	// an expired account is refused up front on later calls
	if err := profile(f.ctx, fac, f.acc.id, gm.srv.URL); !errors.Is(err, gmail.ErrAuth) {
		t.Fatalf("expired account must be refused: %v", err)
	}
}

func TestTokenEndpointOutageIsNotTreatedAsRevocation(t *testing.T) {
	f := newFixture(t, "google")
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	f.storeCreds(t, f.s.box, "A1", "R1", time.Now().Add(-time.Hour))
	tok.set("R1", func() (int, map[string]any) { return 503, map[string]any{"error": "unavailable"} })
	err := profile(f.ctx, f.googleFactory(f.s.box, tok.srv.URL), f.acc.id, gm.srv.URL)
	if err == nil || errors.Is(err, gmail.ErrAuth) {
		t.Fatalf("a 5xx from Google must be a retryable provider error, got %v", err)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM connected_accounts WHERE id=$1`, f.acc.id).Scan(&st)
	if st != "active" {
		t.Fatalf("a token-endpoint outage must not expire the account (%s)", st)
	}
}

func TestMissingRefreshTokenAtConsent(t *testing.T) {
	f := newFixture(t, "google")
	g := &GRPCServer{S: f.s}
	user := uuid.New()
	save := func(access, refresh, email string) (*emailv1.Account, error) {
		res, err := f.s.grantFromToken(f.ctx, googleToken(access, refresh, fullScope, email, true))
		if err != nil || !res.RequiredScopesGranted {
			t.Fatalf("grant: %+v %v", res, err)
		}
		return g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res.GrantId})
	}
	count := func(email string) (n int) {
		f.pool.QueryRow(f.ctx, `SELECT count(*) FROM connected_accounts WHERE user_id=$1 AND email=$2`, user, email).Scan(&n)
		return
	}

	// first consent without a refresh token: refused, nothing half-working is saved
	if _, err := save("A", "", "new@example.com"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FailedPrecondition, got %v", err)
	}
	if count("new@example.com") != 0 {
		t.Fatal("no account may be created without a refresh token")
	}
	// with a refresh token: saved
	acc, err := save("A", "R", "new@example.com")
	if err != nil || acc.Status != "active" {
		t.Fatalf("%+v %v", acc, err)
	}
	// an expired/revoked account whose new consent again lacks a refresh token stays expired (the stored one is dead)
	f.pool.Exec(f.ctx, `UPDATE connected_accounts SET status='expired' WHERE id=$1`, acc.Id)
	if _, err := save("A2", "", "new@example.com"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expired account without a fresh refresh token must be refused: %v", err)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM connected_accounts WHERE id=$1`, acc.Id).Scan(&st)
	if st != "expired" {
		t.Fatalf("status must stay expired, is %s", st)
	}
	// reconsent with a new refresh token revives it
	if acc, err = save("A3", "R3", "new@example.com"); err != nil || acc.Status != "active" {
		t.Fatalf("%+v %v", acc, err)
	}
	f.acc.id, f.user = uuid.MustParse(acc.Id), user
	if _, r, _, _, _, _ := f.creds(t, f.s.box); r != "R3" {
		t.Fatalf("refresh token = %q", r)
	}

	// credentials that exist but hold no refresh token cannot be renewed: reauthorisation required (ErrAuth)
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	tok.set("", ok("never", ""))
	f.storeCreds(t, f.s.box, "OLD", "", time.Now().Add(-time.Hour))
	if err := profile(f.ctx, f.googleFactory(f.s.box, tok.srv.URL), f.acc.id, gm.srv.URL); !errors.Is(err, gmail.ErrAuth) || tok.hits.Load() != 0 {
		t.Fatalf("no refresh token + expired access => ErrAuth without calling Google (hits=%d): %v", tok.hits.Load(), err)
	}
}

// ---- ID token verification of the Gmail consent ----

func TestGmailConsentRejectsUnverifiableIDTokens(t *testing.T) {
	f := newFixture(t, "google")
	foreign := idtokentest.ForeignKey()
	withToken := func(raw string) *oauth2.Token {
		return (&oauth2.Token{AccessToken: "a", RefreshToken: "r", Expiry: time.Now().Add(time.Hour)}).WithExtra(map[string]any{"scope": fullScope, "id_token": raw})
	}
	claims := func(mut func(map[string]any)) map[string]any {
		c := idTokenClaims("jo@example.com", true)
		if mut != nil {
			mut(c)
		}
		return c
	}
	cases := map[string]string{
		"foreign signature":  idtokentest.SignWith(foreign, map[string]any{"alg": "RS256", "kid": "k1"}, claims(nil)),
		"alg none":           idtokentest.SignWith(nil, map[string]any{"alg": "none", "kid": "k1"}, claims(nil)),
		"unknown kid":        idtokentest.SignWith(foreign, map[string]any{"alg": "RS256", "kid": "x"}, claims(nil)),
		"wrong audience":     idp.Sign(claims(func(m map[string]any) { m["aud"] = "other-client" })),
		"wrong issuer":       idp.Sign(claims(func(m map[string]any) { m["iss"] = "https://evil.example" })),
		"expired":            idp.Sign(claims(func(m map[string]any) { m["exp"] = time.Now().Add(-time.Hour).Unix() })),
		"email unverified":   idp.Sign(claims(func(m map[string]any) { m["email_verified"] = false })),
		"unsigned (old fmt)": "h." + base64.RawURLEncoding.EncodeToString([]byte(`{"email":"jo@example.com","email_verified":true}`)) + ".s",
		"empty":              "",
	}
	for name, raw := range cases {
		if _, err := f.s.grantFromToken(f.ctx, withToken(raw)); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: want InvalidArgument, got %v", name, err)
		}
	}
	var n int
	f.pool.QueryRow(f.ctx, `SELECT count(*) FROM oauth_grants`).Scan(&n)
	if n != 0 {
		t.Fatalf("no grant may be stored from an unverified ID token (%d)", n)
	}
	// a correctly signed token works
	if res, err := f.s.grantFromToken(f.ctx, withToken(idToken("jo@example.com", true))); err != nil || res.Email != "jo@example.com" {
		t.Fatalf("%+v %v", res, err)
	}
}

func TestBroaderThanReadonlyScopesAreRefused(t *testing.T) {
	f := newFixture(t, "google")
	for _, scope := range []string{
		"openid email https://www.googleapis.com/auth/gmail.readonly https://www.googleapis.com/auth/gmail.modify",
		"openid email https://www.googleapis.com/auth/gmail.readonly https://www.googleapis.com/auth/gmail.send",
		"openid email https://www.googleapis.com/auth/gmail.readonly https://mail.google.com/",
	} {
		res, err := f.s.grantFromToken(f.ctx, googleToken("a", "r", scope, "jo@example.com", true))
		if err != nil || res.RequiredScopesGranted || res.GrantId != "" {
			t.Errorf("%q must not be accepted: %+v %v", scope, res, err)
		}
	}
}

// ---- key rotation ----

func TestKeyRotationReadsOldDataAndRewraps(t *testing.T) {
	f := newFixture(t, "google") // box = 32 zero bytes, version 1
	k1 := base64.StdEncoding.EncodeToString(make([]byte, 32))
	k2 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("\x02", 32)))
	box2, err := crypto.NewVersioned(k2, 2, k1, 1)
	if err != nil {
		t.Fatal(err)
	}
	tok, gm := newTokenEndpoint(t), newGmailStub(t)
	tok.set("R1", ok("A2", ""))
	f.storeCreds(t, f.s.box, "A1", "R1", time.Now().Add(-time.Hour)) // sealed under key v1

	// the rotated deployment (v2 + previous v1) can still read v1 data and re-seals what it touches under v2
	if err := profile(f.ctx, f.googleFactory(box2, tok.srv.URL), f.acc.id, gm.srv.URL); err != nil {
		t.Fatal(err)
	}
	if a, r, ver, _, _, _ := f.creds(t, box2); a != "A2" || r != "R1" || ver != 2 {
		t.Fatalf("refresh must re-seal under key v2: %q %q v%d", a, r, ver)
	}
	only2, _ := crypto.NewVersioned(k2, 2, "", 0)
	if _, r, _, _, _, _ := f.creds(t, only2); r != "R1" {
		t.Fatal("after re-sealing, the previous key is no longer needed")
	}

	// bulk rewrap of a credential nobody has touched
	f.storeCreds(t, f.s.box, "B1", "S1", time.Now().Add(time.Hour)) // back to v1
	n, err := gmail.RewrapCredentials(f.ctx, f.pool, box2)
	if err != nil || n != 1 {
		t.Fatalf("rewrapped %d: %v", n, err)
	}
	if a, r, ver, _, _, _ := f.creds(t, only2); a != "B1" || r != "S1" || ver != 2 {
		t.Fatalf("%q %q v%d", a, r, ver)
	}
	// without the previous key the old rows cannot be read: fail closed
	f.storeCreds(t, f.s.box, "C1", "T1", time.Now().Add(time.Hour))
	if _, err := gmail.RewrapCredentials(f.ctx, f.pool, only2); err == nil {
		t.Fatal("rewrap without the previous key must fail")
	}
	// a pending grant sealed under v1 is re-sealed under the current key when redeemed
	f.pool.Exec(f.ctx, `DELETE FROM oauth_credentials`)
	encA, _ := f.s.box.Seal([]byte("GA"))
	encR, _ := f.s.box.Seal([]byte("GR"))
	gid := uuid.New()
	f.pool.Exec(f.ctx, `INSERT INTO oauth_grants(id,email,enc_access,enc_refresh,token_expiry,scopes,expires_at,key_version) VALUES($1,'z@example.com',$2,$3,now()+interval '1 hour',$4,now()+interval '5 minutes',1)`,
		gid, encA, encR, []string{readonlyScope})
	s2 := *f.s
	s2.box = box2
	acc, err := s2.consumeGrant(f.ctx, uuid.New(), gid)
	if err != nil {
		t.Fatal(err)
	}
	f.acc.id = acc.id
	if a, r, ver, _, _, _ := f.creds(t, only2); a != "GA" || r != "GR" || ver != 2 {
		t.Fatalf("grant must be re-sealed: %q %q v%d", a, r, ver)
	}
}

// ---- the fake provider guard ----

func TestFakeProviderFailsClosedOutsideLocalDevelopment(t *testing.T) {
	base := Config{GmailProvider: "fake", PublicURL: "http://localhost:15173"}
	if err := base.FakeProviderGuard(); err != nil {
		t.Fatal(err)
	}
	for _, u := range []string{"https://orchhub.example.com", "http://203.0.113.5", "http://app.corp.internal", "://bad"} {
		c := base
		c.PublicURL = u
		if err := c.FakeProviderGuard(); err == nil {
			t.Errorf("%s: fake provider must refuse to start", u)
		}
	}
	prod := base
	prod.Env = "production"
	if err := prod.FakeProviderGuard(); err == nil {
		t.Error("ENV=production must refuse the fake provider")
	}
	prod.AllowInsecureDev = true
	if err := prod.FakeProviderGuard(); err != nil {
		t.Errorf("test-only override: %v", err)
	}
	real := Config{GmailProvider: "google", PublicURL: "https://orchhub.example.com", Env: "production"}
	if err := real.FakeProviderGuard(); err != nil {
		t.Errorf("google provider is never restricted: %v", err)
	}
}
