package auth

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	emailv1 "orchhub/internal/gen/emailv1"
)

// Routes registers /auth/*.
func (s *Service) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /auth/config", s.config)
	mux.HandleFunc("POST /auth/logout", func(w http.ResponseWriter, r *http.Request) {
		s.Revoke(r.Context(), r)
		s.clearCookie(w, CookieName)
		writeJSON(w, 200, map[string]bool{"ok": true})
	})
	mux.HandleFunc("GET /auth/google/start", s.googleStart)
	mux.HandleFunc("GET /auth/google/callback", s.googleCallback)
	mux.HandleFunc("GET /auth/gmail/start", s.gmailStart)
	mux.HandleFunc("GET /auth/gmail/callback", s.gmailCallback)
	if s.Cfg.DevAuth {
		// Development only: sign in as any email without Google; attach a fake Gmail account (GMAIL_PROVIDER=fake).
		mux.HandleFunc("POST /auth/dev-login", func(w http.ResponseWriter, r *http.Request) {
			var in struct{ Email string }
			if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in) != nil || !strings.Contains(in.Email, "@") {
				writeJSON(w, 400, map[string]string{"error": "email required"})
				return
			}
			id, err := s.upsertByEmail(r.Context(), in.Email)
			if err != nil {
				writeJSON(w, 500, map[string]string{"error": "login failed"})
				return
			}
			if _, err := s.CreateSession(r.Context(), w, id, r.UserAgent()); err != nil {
				writeJSON(w, 500, map[string]string{"error": "login failed"})
				return
			}
			writeJSON(w, 200, map[string]string{"userId": id.String()})
		})
		mux.HandleFunc("POST /auth/dev-connect", func(w http.ResponseWriter, r *http.Request) {
			uid, ok := UserID(r.Context())
			if !ok {
				writeJSON(w, 401, map[string]string{"error": "not authenticated"})
				return
			}
			var in struct{ Email string }
			if json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&in) != nil || !strings.Contains(in.Email, "@") {
				writeJSON(w, 400, map[string]string{"error": "email required"})
				return
			}
			acc, err := s.Email.ConnectDevAccount(r.Context(), &emailv1.ConnectDevAccountRequest{UserId: uid.String(), Email: in.Email})
			switch status.Code(err) {
			case codes.OK:
				writeJSON(w, 200, map[string]any{"ok": true, "accountId": acc.Id})
			case codes.FailedPrecondition, codes.Unimplemented, codes.PermissionDenied:
				writeJSON(w, 501, map[string]string{"error": "dev mailbox accounts are not enabled (GMAIL_PROVIDER=fake)"})
			default:
				writeJSON(w, 502, map[string]string{"error": "connect failed"})
			}
		})
	}
}

func (s *Service) config(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"devAuth": s.Cfg.DevAuth, "googleConfigured": s.Cfg.googleConfigured(),
		"gmailProvider": "unknown", "devAccounts": false, "gmailOAuthConfigured": false}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if pc, err := s.Email.GetProviderConfig(ctx, &emailv1.GetProviderConfigRequest{}); err == nil {
		out["gmailProvider"], out["devAccounts"], out["gmailOAuthConfigured"] = pc.Provider, pc.DevAccountsEnabled, pc.OauthConfigured
	}
	writeJSON(w, 200, out)
}
