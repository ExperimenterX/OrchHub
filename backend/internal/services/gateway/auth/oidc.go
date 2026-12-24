package auth

import (
	"context"
	"crypto/subtle"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
	"golang.org/x/oauth2"

	"orchhub/internal/platform/idtoken"
)

// oidcConfig is the Google sign-in client: identity scopes ONLY (never a mailbox scope).
func (s *Service) oidcConfig() *oauth2.Config {
	return &oauth2.Config{
		ClientID: s.Cfg.GoogleClientID, ClientSecret: s.Cfg.GoogleClientSecret,
		RedirectURL: strings.TrimRight(s.Cfg.PublicURL, "/") + "/auth/google/callback",
		Scopes:      []string{"openid", "email", "profile"},
		Endpoint:    oauth2.Endpoint{AuthURL: s.Cfg.GoogleAuthURL, TokenURL: s.Cfg.GoogleTokenURL},
	}
}

type oidcState struct{ State, Nonce, Verifier string }

// idVerifier returns the ID-token verifier (signature via Google's JWKS, issuer, audience, expiry).
func (s *Service) idVerifier() *idtoken.Verifier {
	s.vOnce.Do(func() {
		if s.Verifier != nil {
			return
		}
		v := idtoken.ForGoogle(s.Cfg.GoogleClientID, s.Cfg.GoogleJWKSURL, s.Cfg.GoogleIssuer, s.HTTPClient)
		v.Now = s.now
		s.Verifier = v
	})
	return s.Verifier
}

func (s *Service) back(w http.ResponseWriter, r *http.Request, path, query string) {
	http.Redirect(w, r, strings.TrimRight(s.Cfg.FrontendOrigin, "/")+path+"?"+query, http.StatusFound)
}

// GET /auth/google/start: begins OpenID Connect (authorization code + PKCE S256 + nonce + state).
func (s *Service) googleStart(w http.ResponseWriter, r *http.Request) {
	if !s.Cfg.googleConfigured() {
		writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "Google sign-in is not configured (GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET are placeholders)"})
		return
	}
	state, nonce, verifier := randToken(24), randToken(24), oauth2.GenerateVerifier()
	// nonce + PKCE verifier are kept server-side in a one-time record; the browser only holds the opaque state.
	s.Pool.Exec(r.Context(), `DELETE FROM oidc_logins WHERE expires_at < $1`, s.now())
	if _, err := s.Pool.Exec(r.Context(), `INSERT INTO oidc_logins(state_hash,nonce,verifier,expires_at) VALUES($1,$2,$3,$4)`,
		hashToken(state), nonce, verifier, s.now().Add(stateTTL)); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "server error"})
		return
	}
	http.SetCookie(w, &http.Cookie{Name: oidcCookie, Value: state, Path: "/auth/google", MaxAge: 600,
		HttpOnly: true, SameSite: http.SameSiteLaxMode, Secure: s.Cfg.Secure})
	url := s.oidcConfig().AuthCodeURL(state, oauth2.S256ChallengeOption(verifier),
		oauth2.SetAuthURLParam("nonce", nonce), oauth2.SetAuthURLParam("prompt", "select_account"))
	http.Redirect(w, r, url, http.StatusFound)
}

// GET /auth/google/callback
func (s *Service) googleCallback(w http.ResponseWriter, r *http.Request) {
	fail := func(code string) {
		s.clearCookie(w, oidcCookie)
		s.back(w, r, "/login", "auth_error="+url.QueryEscape(code))
	}
	q := r.URL.Query()
	if q.Get("error") != "" {
		fail("access_denied")
		return
	}
	// the state in the browser cookie must equal the one in the URL (login-CSRF), and the server-side record behind it
	// must be unused and unexpired; it is consumed atomically so a replayed callback is refused.
	c, err := r.Cookie(oidcCookie)
	if err != nil || c.Value == "" || subtle.ConstantTimeCompare([]byte(c.Value), []byte(q.Get("state"))) != 1 {
		fail("invalid_state")
		return
	}
	var st oidcState
	st.State = c.Value
	err = s.Pool.QueryRow(r.Context(), `UPDATE oidc_logins SET used_at=$2 WHERE state_hash=$1 AND used_at IS NULL AND expires_at > $2 RETURNING nonce, verifier`,
		hashToken(st.State), s.now()).Scan(&st.Nonce, &st.Verifier)
	if err != nil {
		fail("invalid_state")
		return
	}
	ctx := r.Context()
	if s.HTTPClient != nil {
		ctx = context.WithValue(ctx, oauth2.HTTPClient, s.HTTPClient)
	}
	tok, err := s.oidcConfig().Exchange(ctx, q.Get("code"), oauth2.VerifierOption(st.Verifier))
	if err != nil {
		fail("exchange_failed")
		return
	}
	idt, _ := tok.Extra("id_token").(string)
	claims, err := s.idVerifier().Verify(ctx, idt, st.Nonce, true)
	if err != nil {
		fail("invalid_id_token")
		return
	}
	uid, err := s.upsertGoogleUser(r.Context(), claims)
	if err != nil {
		fail("server")
		return
	}
	s.clearCookie(w, oidcCookie)
	if _, err := s.CreateSession(r.Context(), w, uid, r.UserAgent()); err != nil {
		fail("server")
		return
	}
	http.Redirect(w, r, strings.TrimRight(s.Cfg.FrontendOrigin, "/")+"/", http.StatusFound)
}

// upsertGoogleUser resolves (provider, subject) to a user: returning identity -> same user; unknown identity with a
// known email -> link; otherwise a new user.
func (s *Service) upsertGoogleUser(ctx context.Context, c *idtoken.Claims) (uuid.UUID, error) {
	email := strings.ToLower(strings.TrimSpace(c.Email))
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback(ctx)
	var uid uuid.UUID
	err = tx.QueryRow(ctx, `SELECT user_id FROM oauth_identities WHERE provider='google' AND subject=$1`, c.Subject).Scan(&uid)
	if err != nil {
		// no identity yet: reuse the user with this verified email, else create one
		err = tx.QueryRow(ctx, `INSERT INTO users(id,email) VALUES($1,$2) ON CONFLICT (lower(email)) DO UPDATE SET email=users.email RETURNING id`,
			uuid.New(), email).Scan(&uid)
		if err != nil {
			return uuid.Nil, err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO oauth_identities(id,user_id,provider,subject,email,email_verified) VALUES($1,$2,'google',$3,$4,true)
			ON CONFLICT (provider, subject) DO NOTHING`, uuid.New(), uid, c.Subject, email); err != nil {
			return uuid.Nil, err
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE users SET last_login_at=$2,
		display_name=COALESCE(NULLIF($3,''), display_name), picture_url=COALESCE(NULLIF($4,''), picture_url) WHERE id=$1`,
		uid, s.now(), c.Name, c.Picture); err != nil {
		return uuid.Nil, err
	}
	return uid, tx.Commit(ctx)
}
