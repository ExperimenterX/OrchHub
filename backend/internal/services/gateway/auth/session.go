// Package auth is the gateway's identity module: server-side sessions (opaque HttpOnly cookie, only a hash is
// stored), Google sign-in via OpenID Connect (identity only), the separate Gmail read-authorization flow, and a
// development-only login. Identity never grants mailbox access and mailbox authorization never creates a login.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/corr"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/idtoken"
	"orchhub/internal/platform/outbox"
)

const (
	CookieName = "orchhub_session"
	oidcCookie = "orchhub_oidc"
	touchEvery = time.Minute
)

type Config struct {
	DevAuth            bool
	PublicURL          string
	FrontendOrigin     string
	Secure             bool
	GoogleClientID     string
	GoogleClientSecret string
	GoogleAuthURL      string
	GoogleTokenURL     string
	GoogleIssuer       string
	GoogleJWKSURL      string // Google signing keys (default https://www.googleapis.com/oauth2/v3/certs)
	SessionTTL         time.Duration
	SessionIdle        time.Duration
}

func (c Config) googleConfigured() bool {
	return c.GoogleClientID != "" && !strings.HasPrefix(c.GoogleClientID, "REPLACE_ME") &&
		c.GoogleClientSecret != "" && !strings.HasPrefix(c.GoogleClientSecret, "REPLACE_ME")
}

type Service struct {
	Cfg        Config
	Pool       *pgxpool.Pool
	Email      emailv1.EmailIntegrationServiceClient
	HTTPClient *http.Client     // used for the Google token exchange (tests inject a fake)
	Now        func() time.Time // test hook
	// Verifier checks Google ID tokens; built from Cfg on first use when nil (tests inject one).
	Verifier *idtoken.Verifier
	vOnce    sync.Once
}

type ctxKey int

const (
	userKey ctxKey = iota
	sessionKey
)

func UserID(ctx context.Context) (uuid.UUID, bool) {
	u, ok := ctx.Value(userKey).(uuid.UUID)
	return u, ok
}

func SessionID(ctx context.Context) (uuid.UUID, bool) {
	u, ok := ctx.Value(sessionKey).(uuid.UUID)
	return u, ok
}

// WithUser attaches an authenticated user (tests and the middleware).
func WithUser(ctx context.Context, id uuid.UUID) context.Context {
	return context.WithValue(ctx, userKey, id)
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func hashToken(tok string) []byte { h := sha256.Sum256([]byte(tok)); return h[:] }

func randToken(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// CreateSession stores a new session for the user and sets the opaque cookie.
func (s *Service) CreateSession(ctx context.Context, w http.ResponseWriter, userID uuid.UUID, userAgent string) (uuid.UUID, error) {
	tok := randToken(32)
	id := uuid.New()
	now := s.now()
	exp := now.Add(s.Cfg.SessionTTL)
	if len(userAgent) > 300 {
		userAgent = userAgent[:300]
	}
	if _, err := s.Pool.Exec(ctx, `INSERT INTO sessions(id,user_id,token_hash,created_at,expires_at,last_seen_at,user_agent) VALUES($1,$2,$3,$4,$5,$4,$6)`,
		id, userID, hashToken(tok), now, exp, userAgent); err != nil {
		return uuid.Nil, err
	}
	http.SetCookie(w, &http.Cookie{Name: CookieName, Value: tok, Path: "/", Expires: exp, HttpOnly: true,
		SameSite: http.SameSiteLaxMode, Secure: s.Cfg.Secure})
	return id, nil
}

var errUnauth = errors.New("not authenticated")

// sessionFor resolves the cookie to (user, session) enforcing revocation, absolute expiry and idle timeout.
func (s *Service) sessionFor(ctx context.Context, r *http.Request) (uuid.UUID, uuid.UUID, error) {
	c, err := r.Cookie(CookieName)
	if err != nil || c.Value == "" {
		return uuid.Nil, uuid.Nil, errUnauth
	}
	now := s.now()
	var sid, uid uuid.UUID
	var seen time.Time
	err = s.Pool.QueryRow(ctx, `SELECT s.id, s.user_id, s.last_seen_at FROM sessions s
		WHERE s.token_hash=$1 AND s.revoked_at IS NULL AND s.expires_at > $2 AND s.last_seen_at > $3`,
		hashToken(c.Value), now, now.Add(-s.Cfg.SessionIdle)).Scan(&sid, &uid, &seen)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, uuid.Nil, errUnauth
	}
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	if now.Sub(seen) > touchEvery { // sliding idle window, written at most once a minute
		s.Pool.Exec(ctx, `UPDATE sessions SET last_seen_at=$2 WHERE id=$1`, sid, now)
	}
	return uid, sid, nil
}

// Authenticate resolves the session cookie to a user id (used by /ws).
func (s *Service) Authenticate(r *http.Request) (uuid.UUID, error) {
	uid, _, err := s.sessionFor(r.Context(), r)
	return uid, err
}

// Middleware attaches the user/session ids when a valid session exists (it does not reject; resolvers check).
func (s *Service) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if uid, sid, err := s.sessionFor(r.Context(), r); err == nil {
			ctx := context.WithValue(r.Context(), userKey, uid)
			ctx = context.WithValue(ctx, sessionKey, sid)
			r = r.WithContext(ctx)
		}
		next.ServeHTTP(w, r)
	})
}

// Revoke ends the session behind the request's cookie.
func (s *Service) Revoke(ctx context.Context, r *http.Request) {
	if c, err := r.Cookie(CookieName); err == nil && c.Value != "" {
		s.Pool.Exec(ctx, `UPDATE sessions SET revoked_at=$2 WHERE token_hash=$1 AND revoked_at IS NULL`, hashToken(c.Value), s.now())
	}
}

func (s *Service) clearCookie(w http.ResponseWriter, name string) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: "", Path: "/", MaxAge: -1, HttpOnly: true, SameSite: http.SameSiteLaxMode, Secure: s.Cfg.Secure})
}

// PurgeExpired deletes sessions/states that can never be used again (housekeeping, run periodically).
func (s *Service) PurgeExpired(ctx context.Context) {
	now := s.now()
	s.Pool.Exec(ctx, `DELETE FROM oauth_states WHERE expires_at < $1`, now)
	s.Pool.Exec(ctx, `DELETE FROM sessions WHERE expires_at < $1 OR revoked_at < $2 OR last_seen_at < $3`,
		now, now.Add(-24*time.Hour), now.Add(-s.Cfg.SessionIdle))
}

// ---- users ----

type UserInfo struct {
	ID          uuid.UUID
	Email       string
	DisplayName string
	PictureURL  string
}

func (s *Service) User(ctx context.Context, id uuid.UUID) (UserInfo, error) {
	u := UserInfo{ID: id}
	var dn, pic *string
	err := s.Pool.QueryRow(ctx, `SELECT email, display_name, picture_url FROM users WHERE id=$1`, id).Scan(&u.Email, &dn, &pic)
	if dn != nil {
		u.DisplayName = *dn
	}
	if pic != nil {
		u.PictureURL = *pic
	}
	return u, err
}

// upsertByEmail is used by the dev login (no OIDC subject).
func (s *Service) upsertByEmail(ctx context.Context, email string) (uuid.UUID, error) {
	var id uuid.UUID
	err := s.Pool.QueryRow(ctx, `INSERT INTO users(id,email,last_login_at) VALUES($1,$2,now())
		ON CONFLICT (lower(email)) DO UPDATE SET last_login_at=now() RETURNING id`, uuid.New(), strings.ToLower(strings.TrimSpace(email))).Scan(&id)
	return id, err
}

// EraseUser deletes the user's identity data (user, identities, sessions, notifications) and queues
// UserDataDeletionRequested for every other service, in ONE transaction.
func (s *Service) EraseUser(ctx context.Context, id uuid.UUID) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DELETE FROM notifications WHERE user_id=$1`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM users WHERE id=$1`, id); err != nil { // cascades identities, sessions, oauth_states
		return err
	}
	_, cid := corr.Ensure(ctx)
	if err := outbox.Emit(ctx, tx, "gateway", events.TopicGateway, id.String(), cid, &eventsv1.UserDataDeletionRequested{}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
