package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	emailv1 "orchhub/internal/gen/emailv1"
)

const stateTTL = 10 * time.Minute

// GET /auth/gmail/start?orchestrator=<id>
// Gmail READ authorization (gmail.readonly via the Email Integration Service). Requires a signed-in user; it never
// creates a session and never requests gmail.modify. The `state` is a one-time server-side record bound to the
// session that started the flow.
func (s *Service) gmailStart(w http.ResponseWriter, r *http.Request) {
	uid, sid, err := s.sessionFor(r.Context(), r)
	if err != nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "not authenticated"})
		return
	}
	orch := r.URL.Query().Get("orchestrator")
	if orch != "" {
		if _, err := uuid.Parse(orch); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid orchestrator id"})
			return
		}
	}
	state := randToken(24)
	if _, err := s.Pool.Exec(r.Context(), `INSERT INTO oauth_states(state_hash,user_id,session_id,purpose,orchestrator_id,expires_at) VALUES($1,$2,$3,'gmail',$4,$5)`,
		hashToken(state), uid, sid, orch, s.now().Add(stateTTL)); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "server error"})
		return
	}
	res, err := s.Email.GetAuthorizationURL(r.Context(), &emailv1.GetAuthorizationURLRequest{State: state})
	if err != nil {
		code := http.StatusBadGateway
		msg := "mailbox authorization is unavailable"
		if status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.Unimplemented {
			code, msg = http.StatusNotImplemented, "Gmail OAuth credentials are not configured on the email integration service"
		}
		writeJSON(w, code, map[string]string{"error": msg})
		return
	}
	http.Redirect(w, r, res.Url, http.StatusFound)
}

// GET /auth/gmail/callback
func (s *Service) gmailCallback(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	orch := ""
	dest := func(query string) {
		path := "/integrations"
		if orch != "" {
			path = "/o/" + url.PathEscape(orch) + "/onboarding"
		}
		s.back(w, r, path, query)
	}
	uid, sid, err := s.sessionFor(r.Context(), r)
	if err != nil {
		s.back(w, r, "/login", "auth_error=session_required")
		return
	}
	// consume the one-time state; it must belong to THIS session
	var boundUser, boundSession uuid.UUID
	var expires time.Time
	var used *time.Time
	err = s.Pool.QueryRow(r.Context(), `SELECT user_id, session_id, orchestrator_id, expires_at, used_at FROM oauth_states WHERE state_hash=$1`,
		hashToken(q.Get("state"))).Scan(&boundUser, &boundSession, &orch, &expires, &used)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && (used != nil || s.now().After(expires) || boundUser != uid || boundSession != sid) {
		orch = ""
		dest("auth_error=invalid_state")
		return
	}
	if err != nil {
		dest("auth_error=server")
		return
	}
	if tag, _ := s.Pool.Exec(r.Context(), `UPDATE oauth_states SET used_at=$2 WHERE state_hash=$1 AND used_at IS NULL`, hashToken(q.Get("state")), s.now()); tag.RowsAffected() != 1 {
		dest("auth_error=invalid_state")
		return
	}
	if q.Get("error") != "" {
		dest("auth_error=access_denied")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	ex, err := s.Email.ExchangeAuthorizationCode(ctx, &emailv1.ExchangeAuthorizationCodeRequest{Code: q.Get("code")})
	if err != nil {
		dest("auth_error=exchange_failed")
		return
	}
	if !ex.RequiredScopesGranted {
		dest("auth_error=gmail_scope_not_granted")
		return
	}
	if _, err := s.Email.SaveAccount(ctx, &emailv1.SaveAccountRequest{UserId: uid.String(), GrantId: ex.GrantId}); err != nil {
		if status.Code(err) == codes.FailedPrecondition { // Google granted no offline access (no refresh token)
			dest("auth_error=refresh_token_missing")
			return
		}
		dest("auth_error=server")
		return
	}
	dest("connected=1")
}

var _ = strings.TrimSpace
