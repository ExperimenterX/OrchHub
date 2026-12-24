// Package idtoken verifies Google (OpenID Connect) ID tokens: RS256 signature against the provider's JWKS
// (cached, honouring Cache-Control, refreshed on an unknown key id), issuer, audience, expiry/issued-at (with a small
// leeway), optional nonce and a verified email. It is standard-library only.
package idtoken

import (
	"context"
	"crypto"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultJWKSURL is Google's published signing-key set.
const DefaultJWKSURL = "https://www.googleapis.com/oauth2/v3/certs"

// ErrInvalid is returned (wrapped, with a reason) for every verification failure.
var ErrInvalid = errors.New("invalid id_token")

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// Claims are the verified claims.
type Claims struct {
	Issuer        string
	Subject       string
	Audience      []string
	Expiry        time.Time
	IssuedAt      time.Time
	Nonce         string
	Email         string
	EmailVerified bool
	Name          string
	Picture       string
}

// Verifier validates ID tokens for one client (audience).
type Verifier struct {
	JWKSURL  string   // default DefaultJWKSURL (overridable for tests / discovery)
	Issuers  []string // accepted iss values; default Google's two spellings
	Audience string   // the OAuth client id
	Leeway   time.Duration
	HTTP     *http.Client
	Now      func() time.Time
	// MinRefresh bounds how often an unknown key id may trigger a JWKS fetch (default 1 minute).
	MinRefresh time.Duration

	mu        sync.Mutex
	keys      map[string]*rsa.PublicKey
	expires   time.Time
	lastFetch time.Time
}

var googleIssuers = []string{"https://accounts.google.com", "accounts.google.com"}

// ForGoogle builds a verifier for Google. issuer is the configured issuer ("" = Google's defaults); when it is the
// default one, Google's alternative spelling is accepted too.
func ForGoogle(audience, jwksURL, issuer string, hc *http.Client) *Verifier {
	iss := googleIssuers
	if issuer != "" && issuer != "https://accounts.google.com" {
		iss = []string{issuer}
	}
	return &Verifier{JWKSURL: jwksURL, Issuers: iss, Audience: audience, HTTP: hc}
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

type header struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type rawClaims struct {
	Iss           string          `json:"iss"`
	Sub           string          `json:"sub"`
	Aud           json.RawMessage `json:"aud"`
	Exp           json.Number     `json:"exp"`
	Iat           json.Number     `json:"iat"`
	Nonce         string          `json:"nonce"`
	Email         string          `json:"email"`
	EmailVerified json.RawMessage `json:"email_verified"`
	Name          string          `json:"name"`
	Picture       string          `json:"picture"`
}

// Verify checks raw. When wantNonce is non-empty the token's nonce must equal it (constant time); callers that run
// an authorization flow with a nonce MUST pass it. requireVerifiedEmail makes email + email_verified mandatory.
func (v *Verifier) Verify(ctx context.Context, raw, wantNonce string, requireVerifiedEmail bool) (*Claims, error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 3 {
		return nil, invalid("not a compact JWS")
	}
	hb, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, invalid("bad header encoding")
	}
	var h header
	if json.Unmarshal(hb, &h) != nil {
		return nil, invalid("bad header")
	}
	if h.Alg != "RS256" { // rejects none / HS256 key-confusion
		return nil, invalid("unsupported alg %q", h.Alg)
	}
	if h.Kid == "" {
		return nil, invalid("missing kid")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) == 0 {
		return nil, invalid("bad signature encoding")
	}
	key, err := v.key(ctx, h.Kid)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], sig) != nil {
		return nil, invalid("signature mismatch")
	}

	pb, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, invalid("bad payload encoding")
	}
	var rc rawClaims
	dec := json.NewDecoder(strings.NewReader(string(pb)))
	dec.UseNumber()
	if dec.Decode(&rc) != nil {
		return nil, invalid("bad payload")
	}
	c := &Claims{Issuer: rc.Iss, Subject: rc.Sub, Nonce: rc.Nonce, Email: strings.TrimSpace(rc.Email), Name: rc.Name, Picture: rc.Picture}
	c.EmailVerified = truthy(rc.EmailVerified)

	issuers := v.Issuers
	if len(issuers) == 0 {
		issuers = googleIssuers
	}
	okIss := false
	for _, i := range issuers {
		if rc.Iss == i {
			okIss = true
		}
	}
	if !okIss {
		return nil, invalid("issuer %q not accepted", rc.Iss)
	}
	var one string
	if json.Unmarshal(rc.Aud, &one) == nil {
		c.Audience = []string{one}
	} else if json.Unmarshal(rc.Aud, &c.Audience) != nil {
		return nil, invalid("bad aud")
	}
	if v.Audience == "" {
		return nil, invalid("verifier has no audience configured")
	}
	okAud := false
	for _, a := range c.Audience {
		if a == v.Audience {
			okAud = true
		}
	}
	if !okAud {
		return nil, invalid("audience mismatch")
	}
	if c.Subject == "" {
		return nil, invalid("missing sub")
	}
	leeway := v.Leeway
	if leeway == 0 {
		leeway = 2 * time.Minute
	}
	now := v.now()
	exp, err := rc.Exp.Int64()
	if err != nil || exp == 0 {
		return nil, invalid("missing exp")
	}
	c.Expiry = time.Unix(exp, 0)
	if !now.Add(-leeway).Before(c.Expiry) {
		return nil, invalid("token expired")
	}
	if iat, err := rc.Iat.Int64(); err == nil && iat != 0 {
		c.IssuedAt = time.Unix(iat, 0)
		if c.IssuedAt.After(now.Add(leeway)) {
			return nil, invalid("issued in the future")
		}
	}
	if wantNonce != "" && subtle.ConstantTimeCompare([]byte(c.Nonce), []byte(wantNonce)) != 1 {
		return nil, invalid("nonce mismatch")
	}
	if requireVerifiedEmail && (c.Email == "" || !c.EmailVerified) {
		return nil, invalid("email missing or not verified")
	}
	return c, nil
}

// truthy accepts a JSON bool or the string "true" (Google has historically sent both).
func truthy(r json.RawMessage) bool {
	var b bool
	if json.Unmarshal(r, &b) == nil {
		return b
	}
	var s string
	return json.Unmarshal(r, &s) == nil && strings.EqualFold(s, "true")
}

// ---- JWKS ----

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	N   string `json:"n"`
	E   string `json:"e"`
}

// key returns the cached key for kid, refreshing the set when it is stale or kid is unknown (rate limited).
func (v *Verifier) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := v.now()
	if k, ok := v.keys[kid]; ok && now.Before(v.expires) {
		return k, nil
	}
	min := v.MinRefresh
	if min == 0 {
		min = time.Minute
	}
	stale := v.keys == nil || !now.Before(v.expires)
	if !stale && now.Sub(v.lastFetch) < min {
		return nil, invalid("unknown key id")
	}
	if err := v.fetchLocked(ctx, now); err != nil {
		// keep serving a stale-but-known key if the provider is briefly unreachable
		if k, ok := v.keys[kid]; ok {
			return k, nil
		}
		return nil, err
	}
	k, ok := v.keys[kid]
	if !ok {
		return nil, invalid("unknown key id")
	}
	return k, nil
}

var maxAge = regexp.MustCompile(`max-age=(\d+)`)

func (v *Verifier) fetchLocked(ctx context.Context, now time.Time) error {
	url := v.JWKSURL
	if url == "" {
		url = DefaultJWKSURL
	}
	hc := v.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("jwks fetch: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("jwks fetch: status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return fmt.Errorf("jwks decode: %w", err)
	}
	keys := map[string]*rsa.PublicKey{}
	for _, k := range set.Keys {
		if k.Kty != "RSA" || k.Kid == "" || (k.Use != "" && k.Use != "sig") || (k.Alg != "" && k.Alg != "RS256") {
			continue
		}
		nb, err1 := base64.RawURLEncoding.DecodeString(k.N)
		eb, err2 := base64.RawURLEncoding.DecodeString(k.E)
		if err1 != nil || err2 != nil || len(nb) < 256 { // >= 2048-bit moduli only
			continue
		}
		e := new(big.Int).SetBytes(eb)
		if !e.IsInt64() || e.Int64() < 3 || e.Int64() > 1<<31-1 {
			continue
		}
		keys[k.Kid] = &rsa.PublicKey{N: new(big.Int).SetBytes(nb), E: int(e.Int64())}
	}
	if len(keys) == 0 {
		return errors.New("jwks contains no usable RSA keys")
	}
	ttl := time.Hour
	if m := maxAge.FindStringSubmatch(resp.Header.Get("Cache-Control")); m != nil {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			ttl = time.Duration(n) * time.Second
		}
	}
	if ttl < time.Minute {
		ttl = time.Minute
	}
	if ttl > 24*time.Hour {
		ttl = 24 * time.Hour
	}
	v.keys, v.expires, v.lastFetch = keys, now.Add(ttl), now
	return nil
}
