package idtoken_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"orchhub/internal/platform/idtoken"
	"orchhub/internal/platform/idtoken/idtokentest"
)

const aud = "client-1.apps.googleusercontent.com"

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.t = c.t.Add(d); c.mu.Unlock() }

func setup(t *testing.T) (*idtokentest.Provider, *idtoken.Verifier, *clock) {
	p := idtokentest.New(t)
	ck := &clock{t: time.Now()}
	v := idtoken.ForGoogle(aud, p.URL(), "", nil)
	v.Now = ck.now
	return p, v, ck
}

func claims(ck *clock, mut func(map[string]any)) map[string]any {
	m := map[string]any{"iss": "https://accounts.google.com", "aud": aud, "sub": "s1", "exp": ck.now().Add(time.Hour).Unix(),
		"iat": ck.now().Unix(), "nonce": "n1", "email": "a@b.co", "email_verified": true}
	if mut != nil {
		mut(m)
	}
	return m
}

func TestVerifyAcceptsValidTokenAndAlternativeIssuer(t *testing.T) {
	p, v, ck := setup(t)
	c, err := v.Verify(context.Background(), p.Sign(claims(ck, nil)), "n1", true)
	if err != nil || c.Subject != "s1" || c.Email != "a@b.co" {
		t.Fatalf("valid: %v %+v", err, c)
	}
	if _, err := v.Verify(context.Background(), p.Sign(claims(ck, func(m map[string]any) { m["iss"] = "accounts.google.com" })), "n1", true); err != nil {
		t.Fatalf("alt issuer: %v", err)
	}
	// aud as an array and email_verified as the string "true"
	if _, err := v.Verify(context.Background(), p.Sign(claims(ck, func(m map[string]any) { m["aud"] = []string{"x", aud}; m["email_verified"] = "true" })), "n1", true); err != nil {
		t.Fatalf("array aud / string bool: %v", err)
	}
}

func TestVerifyRejections(t *testing.T) {
	p, v, ck := setup(t)
	ctx := context.Background()
	foreign := idtokentest.ForeignKey()
	good := p.Sign(claims(ck, nil))
	parts := strings.Split(good, ".")
	cases := map[string]string{
		"bad signature (foreign key, known kid)": idtokentest.SignWith(foreign, map[string]any{"alg": "RS256", "kid": "k1"}, claims(ck, nil)),
		"tampered payload":                       parts[0] + "." + strings.Replace(parts[1], parts[1][:4], "AAAA", 1) + "." + parts[2],
		"alg none":                               idtokentest.SignWith(nil, map[string]any{"alg": "none", "kid": "k1"}, claims(ck, nil)),
		"alg HS256":                              idtokentest.SignWith(foreign, map[string]any{"alg": "HS256", "kid": "k1"}, claims(ck, nil)),
		"unknown kid":                            idtokentest.SignWith(foreign, map[string]any{"alg": "RS256", "kid": "zzz"}, claims(ck, nil)),
		"missing kid":                            idtokentest.SignWith(foreign, map[string]any{"alg": "RS256"}, claims(ck, nil)),
		"wrong issuer":                           p.Sign(claims(ck, func(m map[string]any) { m["iss"] = "https://evil.example" })),
		"wrong audience":                         p.Sign(claims(ck, func(m map[string]any) { m["aud"] = "other" })),
		"expired":                                p.Sign(claims(ck, func(m map[string]any) { m["exp"] = ck.now().Add(-10 * time.Minute).Unix() })),
		"missing exp":                            p.Sign(claims(ck, func(m map[string]any) { delete(m, "exp") })),
		"iat in the future":                      p.Sign(claims(ck, func(m map[string]any) { m["iat"] = ck.now().Add(time.Hour).Unix() })),
		"wrong nonce":                            p.Sign(claims(ck, func(m map[string]any) { m["nonce"] = "other" })),
		"email not verified":                     p.Sign(claims(ck, func(m map[string]any) { m["email_verified"] = false })),
		"email_verified missing":                 p.Sign(claims(ck, func(m map[string]any) { delete(m, "email_verified") })),
		"missing subject":                        p.Sign(claims(ck, func(m map[string]any) { m["sub"] = "" })),
		"garbage":                                "a.b",
	}
	for name, tok := range cases {
		if _, err := v.Verify(ctx, tok, "n1", true); !errors.Is(err, idtoken.ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
	// within leeway an just-expired token is still accepted, beyond it is not
	if _, err := v.Verify(ctx, p.Sign(claims(ck, func(m map[string]any) { m["exp"] = ck.now().Add(-30 * time.Second).Unix() })), "n1", true); err != nil {
		t.Errorf("leeway: %v", err)
	}
	// a verifier with no audience refuses everything
	if _, err := (&idtoken.Verifier{JWKSURL: p.URL()}).Verify(ctx, good, "", false); err == nil {
		t.Error("no audience configured must fail closed")
	}
}

func TestJWKSCachingAndRotation(t *testing.T) {
	p, v, ck := setup(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := v.Verify(ctx, p.Sign(claims(ck, nil)), "n1", true); err != nil {
			t.Fatal(err)
		}
	}
	if p.FetchCount() != 1 {
		t.Fatalf("JWKS must be cached: %d fetches", p.FetchCount())
	}
	// key rotation: a token signed by a new key triggers a refresh once the rate limit allows it
	p.AddKey("k2")
	p.Use("k2")
	if _, err := v.Verify(ctx, p.Sign(claims(ck, nil)), "n1", true); err == nil {
		t.Fatal("refresh inside the minimum interval must not happen (DoS guard)")
	}
	ck.add(2 * time.Minute)
	if _, err := v.Verify(ctx, p.Sign(claims(ck, nil)), "n1", true); err != nil {
		t.Fatalf("rotated key after refresh interval: %v", err)
	}
	if p.FetchCount() != 2 {
		t.Fatalf("fetches = %d", p.FetchCount())
	}
	// expiry (Cache-Control max-age) forces a refetch; a provider outage keeps serving the known key
	ck.add(2 * time.Hour)
	p.Defunct = true
	if _, err := v.Verify(ctx, p.Sign(claims(ck, nil)), "n1", true); err != nil {
		t.Fatalf("stale key while provider is down: %v", err)
	}
	// an unknown kid while the provider is down fails (never trusts it)
	if _, err := v.Verify(ctx, idtokentest.SignWith(idtokentest.ForeignKey(), map[string]any{"alg": "RS256", "kid": "nope"}, claims(ck, nil)), "n1", true); err == nil {
		t.Fatal("unknown kid must fail")
	}
}
