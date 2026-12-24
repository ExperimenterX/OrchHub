// Package idtokentest is a fake OpenID provider signer for tests: it serves a JWKS over httptest and signs RS256
// ID tokens, so verification code is tested against real signatures (never unsigned tokens).
package idtokentest

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type Provider struct {
	Srv *httptest.Server

	mu       sync.Mutex
	keys     map[string]*rsa.PrivateKey
	Fetches  int
	MaxAge   int // Cache-Control max-age seconds (0 = none)
	Defunct  bool
	activeID string
}

// New starts a provider with one key (kid "k1").
func New(t testing.TB) *Provider {
	p := &Provider{keys: map[string]*rsa.PrivateKey{}, MaxAge: 3600}
	p.AddKey("k1")
	p.activeID = "k1"
	p.Srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.Fetches++
		if p.Defunct {
			http.Error(w, "down", 503)
			return
		}
		var set []map[string]string
		for id, k := range p.keys {
			set = append(set, map[string]string{"kty": "RSA", "kid": id, "alg": "RS256", "use": "sig",
				"n": base64.RawURLEncoding.EncodeToString(k.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(k.E)).Bytes())})
		}
		if p.MaxAge > 0 {
			w.Header().Set("Cache-Control", "public, max-age="+itoa(p.MaxAge)+", must-revalidate")
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"keys": set})
	}))
	t.Cleanup(p.Srv.Close)
	return p
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

func (p *Provider) URL() string { return p.Srv.URL + "/certs" }

// AddKey creates a new signing key published in the JWKS.
func (p *Provider) AddKey(kid string) {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	p.mu.Lock()
	p.keys[kid] = k
	p.mu.Unlock()
}

// RemoveKey drops a key from the JWKS (simulates rotation out).
func (p *Provider) RemoveKey(kid string) { p.mu.Lock(); delete(p.keys, kid); p.mu.Unlock() }

// Use selects the key id used by Sign.
func (p *Provider) Use(kid string) { p.mu.Lock(); p.activeID = kid; p.mu.Unlock() }

func (p *Provider) FetchCount() int { p.mu.Lock(); defer p.mu.Unlock(); return p.Fetches }

// Sign returns a compact RS256 JWT for claims signed with the active key.
func (p *Provider) Sign(claims map[string]any) string {
	p.mu.Lock()
	kid := p.activeID
	k := p.keys[kid]
	p.mu.Unlock()
	return SignWith(k, map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid}, claims)
}

// SignWith signs with an arbitrary key/header (for negative tests: foreign key, alg=none, ...).
func SignWith(k *rsa.PrivateKey, hdr, claims map[string]any) string {
	hb, _ := json.Marshal(hdr)
	cb, _ := json.Marshal(claims)
	in := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(cb)
	if k == nil {
		return in + "."
	}
	d := sha256.Sum256([]byte(in))
	sig, err := rsa.SignPKCS1v15(rand.Reader, k, crypto.SHA256, d[:])
	if err != nil {
		panic(err)
	}
	return in + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// ForeignKey generates an unrelated key (not in the JWKS).
func ForeignKey() *rsa.PrivateKey {
	k, _ := rsa.GenerateKey(rand.Reader, 2048)
	return k
}
