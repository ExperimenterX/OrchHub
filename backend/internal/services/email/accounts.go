package email

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/corr"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
)

const readonlyScope = "https://www.googleapis.com/auth/gmail.readonly"

var errAccountNotFound = status.Error(codes.NotFound, "account not found")

type accountRow struct {
	id, userID uuid.UUID
	provider   string
	email      string
	status     string
	scopes     []string
	createdAt  time.Time
	lastSynced *time.Time
}

func (a accountRow) proto() *emailv1.Account {
	p := &emailv1.Account{Id: a.id.String(), Provider: a.provider, Email: a.email, Status: a.status, Scopes: a.scopes,
		CreatedAt: timestamppb.New(a.createdAt), NeedsReauth: a.status == "expired" || a.status == "revoked", ReadOnly: readOnlyScopes(a.scopes)}
	if a.lastSynced != nil {
		p.LastSyncedAt = timestamppb.New(*a.lastSynced)
	}
	return p
}

// readOnlyScopes is true when no scope beyond gmail.readonly (and identity scopes) was granted.
func readOnlyScopes(scopes []string) bool {
	for _, sc := range scopes {
		l := strings.ToLower(sc)
		if strings.Contains(l, "mail.google.com") || (strings.Contains(l, "/auth/gmail.") && !strings.HasSuffix(l, "gmail.readonly")) {
			return false
		}
	}
	return true
}

// accountCols selects the account plus the time of its most recent committed sync (integration status).
const accountCols = `a.id, a.user_id, a.provider, a.email, a.status, a.scopes, a.created_at,
	(SELECT max(c.last_synced_at) FROM sync_checkpoints c WHERE c.account_id=a.id AND c.user_id=a.user_id)`

func scanAccount(r pgx.Row) (accountRow, error) {
	var a accountRow
	err := r.Scan(&a.id, &a.userID, &a.provider, &a.email, &a.status, &a.scopes, &a.createdAt, &a.lastSynced)
	return a, err
}

func (s *Service) listAccounts(ctx context.Context, userID uuid.UUID) ([]*emailv1.Account, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+accountCols+` FROM connected_accounts a WHERE a.user_id=$1 AND a.status<>'disconnected' ORDER BY a.created_at`, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*emailv1.Account
	for rows.Next() {
		a, err := scanAccount(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a.proto())
	}
	return out, rows.Err()
}

func (s *Service) getAccount(ctx context.Context, userID, id uuid.UUID) (accountRow, error) {
	a, err := scanAccount(s.pool.QueryRow(ctx, `SELECT `+accountCols+` FROM connected_accounts a WHERE a.id=$1 AND a.user_id=$2`, id, userID))
	if errors.Is(err, pgx.ErrNoRows) {
		return a, errAccountNotFound
	}
	return a, err
}

// emitStatus queues AccountStatusChanged in the caller's transaction.
func emitStatus(ctx context.Context, tx pg.DBTX, userID uuid.UUID, id uuid.UUID, email, st string) error {
	return outbox.Emit(ctx, tx, producerName, events.TopicEmail, userID.String(), corr.From(ctx),
		&eventsv1.AccountStatusChanged{AccountId: id.String(), AccountEmail: email, Status: st})
}

// tokens is the sealed token set stored on accounts / grants.
type tokens struct {
	encAccess, encRefresh []byte
	expiry                *time.Time
	scopes                []string
	keyVersion            int // key version that sealed encAccess/encRefresh (0 = current)
}

// reseal returns ct sealed under the current key (ct was sealed under version ver).
func (s *Service) reseal(ct []byte, ver int) ([]byte, error) {
	if len(ct) == 0 || ver == s.box.Version() {
		return ct, nil
	}
	plain, err := s.box.OpenV(ct, ver)
	if err != nil {
		return nil, err
	}
	return s.box.Seal(plain)
}

var errNoRefreshToken = status.Error(codes.FailedPrecondition,
	"Google did not grant offline access (no refresh token). Reconnect Gmail and approve access again; remove OrchHub from your Google account permissions first if the prompt does not appear")

// saveAccount upserts the account with already-sealed tokens (nil tokens for fake accounts) and announces it.
func (s *Service) saveAccount(ctx context.Context, userID uuid.UUID, email string, t tokens) (accountRow, error) {
	if len(t.scopes) == 0 {
		t.scopes = []string{readonlyScope}
	}
	email = strings.ToLower(email)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return accountRow{}, err
	}
	defer tx.Rollback(ctx)

	oauthTokens := t.encAccess != nil || t.encRefresh != nil
	var encA, encR []byte
	if oauthTokens {
		ver := t.keyVersion
		if ver == 0 {
			ver = s.box.Version()
		}
		if encA, err = s.reseal(t.encAccess, ver); err != nil {
			return accountRow{}, err
		}
		if encR, err = s.reseal(t.encRefresh, ver); err != nil {
			return accountRow{}, err
		}
		if len(encR) == 0 {
			// The provider sent no refresh token: keep the stored one only if this account is healthy. Otherwise the
			// account would work for about an hour and then silently die, so it is refused (reconnect with consent).
			var exStatus string
			var exRefresh []byte
			var exVer int
			err := tx.QueryRow(ctx, `SELECT a.status, c.enc_refresh, COALESCE(c.key_version,1) FROM connected_accounts a
				LEFT JOIN oauth_credentials c ON c.account_id=a.id
				WHERE a.user_id=$1 AND a.provider='gmail' AND a.email=$2 FOR UPDATE OF a`, userID, email).Scan(&exStatus, &exRefresh, &exVer)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return accountRow{}, err
			}
			if err != nil || exStatus != "active" || len(exRefresh) == 0 {
				return accountRow{}, errNoRefreshToken
			}
			if encR, err = s.reseal(exRefresh, exVer); err != nil {
				return accountRow{}, err
			}
		}
	}
	var id uuid.UUID
	err = tx.QueryRow(ctx, `INSERT INTO connected_accounts(id,user_id,provider,email,scopes,status)
		VALUES($1,$2,'gmail',$3,$4,'active')
		ON CONFLICT (user_id,provider,email) DO UPDATE SET scopes=EXCLUDED.scopes, status='active', updated_at=now()
		RETURNING id`, uuid.New(), userID, email, t.scopes).Scan(&id)
	if err != nil {
		return accountRow{}, err
	}
	if oauthTokens {
		if _, err := tx.Exec(ctx, `INSERT INTO oauth_credentials(account_id,user_id,enc_access,enc_refresh,token_expiry,key_version)
			VALUES($1,$2,$3,$4,$5,$6)
			ON CONFLICT (account_id) DO UPDATE SET enc_access=EXCLUDED.enc_access, enc_refresh=EXCLUDED.enc_refresh,
			  token_expiry=EXCLUDED.token_expiry, key_version=EXCLUDED.key_version, updated_at=now()`,
			id, userID, encA, encR, t.expiry, s.box.Version()); err != nil {
			return accountRow{}, err
		}
	}
	a, err := scanAccount(tx.QueryRow(ctx, `SELECT `+accountCols+` FROM connected_accounts a WHERE a.id=$1 AND a.user_id=$2`, id, userID))
	if err != nil {
		return a, err
	}
	if err := emitStatus(ctx, tx, userID, a.id, a.email, "active"); err != nil {
		return a, err
	}
	return a, tx.Commit(ctx)
}

// ---- OAuth ----

func (s *Service) authorizationURL(state string) (string, error) {
	if !s.cfg.GoogleConfigured() || s.cfg.GmailProvider != "google" {
		return "", status.Error(codes.FailedPrecondition, "Google OAuth credentials are not configured (GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET placeholders)")
	}
	// offline + consent ensures a refresh token is issued (also on reauthorization)
	// include_granted_scopes=false: this consent covers ONLY the scopes listed in oauth config (gmail.readonly),
	// never anything granted earlier (e.g. by the identity sign-in flow, which has no mailbox scope anyway).
	return s.oauth.AuthCodeURL(state, oauth2.AccessTypeOffline, oauth2.SetAuthURLParam("prompt", "consent"),
		oauth2.SetAuthURLParam("include_granted_scopes", "false")), nil
}

func scopeString(t *oauth2.Token) string { s, _ := t.Extra("scope").(string); return s }

// emailFromIDToken returns the verified mailbox address from the consent's ID token. The token is checked like any
// OIDC ID token (RS256 signature against Google's JWKS, issuer, audience = our client id, expiry, email_verified);
// anything that fails verification yields "" so no account is created from an unverified claim. (The code flow
// carries no nonce: the code is exchanged server-to-server with the client secret, so token injection does not apply.)
func (s *Service) emailFromIDToken(ctx context.Context, t *oauth2.Token) string {
	raw, _ := t.Extra("id_token").(string)
	c, err := s.idv.Verify(ctx, raw, "", true)
	if err != nil {
		s.log.Warn("gmail consent: id_token rejected", "reason", err.Error())
		return ""
	}
	return strings.ToLower(c.Email)
}

// exchangeCode trades the authorization code for tokens and parks them (sealed) in a short-lived grant.
func (s *Service) exchangeCode(ctx context.Context, code string) (*emailv1.ExchangeAuthorizationCodeResponse, error) {
	if !s.cfg.GoogleConfigured() || s.cfg.GmailProvider != "google" {
		return nil, status.Error(codes.FailedPrecondition, "Google OAuth is not configured")
	}
	tok, err := s.oauth.Exchange(ctx, code)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "authorization code exchange failed")
	}
	return s.grantFromToken(ctx, tok)
}

func (s *Service) grantFromToken(ctx context.Context, tok *oauth2.Token) (*emailv1.ExchangeAuthorizationCodeResponse, error) {
	email := s.emailFromIDToken(ctx, tok)
	if email == "" {
		return nil, status.Error(codes.InvalidArgument, "no verified email in the identity token")
	}
	// gmail.readonly is required and NOTHING broader is accepted (never modify/compose/send/full-mailbox access).
	if !strings.Contains(scopeString(tok), "gmail.readonly") || !readOnlyScopes(strings.Fields(scopeString(tok))) {
		return &emailv1.ExchangeAuthorizationCodeResponse{Email: email, RequiredScopesGranted: false}, nil
	}
	encA, err := s.box.Seal([]byte(tok.AccessToken))
	if err != nil {
		return nil, err
	}
	var encR []byte
	if tok.RefreshToken != "" {
		if encR, err = s.box.Seal([]byte(tok.RefreshToken)); err != nil {
			return nil, err
		}
	}
	scopes := strings.Fields(scopeString(tok))
	exp := tok.Expiry
	id := uuid.New()
	s.pool.Exec(ctx, `DELETE FROM oauth_grants WHERE expires_at < now()`)
	if _, err := s.pool.Exec(ctx, `INSERT INTO oauth_grants(id,email,enc_access,enc_refresh,token_expiry,scopes,expires_at,key_version) VALUES($1,$2,$3,$4,$5,$6,now()+interval '10 minutes',$7)`,
		id, email, encA, encR, exp, scopes, s.box.Version()); err != nil {
		return nil, err
	}
	return &emailv1.ExchangeAuthorizationCodeResponse{GrantId: id.String(), Email: email, RequiredScopesGranted: true}, nil
}

// consumeGrant atomically redeems a grant for the user and saves the account.
func (s *Service) consumeGrant(ctx context.Context, userID, grantID uuid.UUID) (accountRow, error) {
	var email string
	var t tokens
	err := s.pool.QueryRow(ctx, `DELETE FROM oauth_grants WHERE id=$1 AND expires_at>now() RETURNING email, enc_access, enc_refresh, token_expiry, scopes, key_version`, grantID).
		Scan(&email, &t.encAccess, &t.encRefresh, &t.expiry, &t.scopes, &t.keyVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return accountRow{}, status.Error(codes.NotFound, "grant not found or expired")
	}
	if err != nil {
		return accountRow{}, err
	}
	return s.saveAccount(ctx, userID, email, t)
}

// ---- disconnect / expiry ----

func (s *Service) disconnect(ctx context.Context, userID, accountID uuid.UUID, deleteData bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var email string
	err = tx.QueryRow(ctx, `UPDATE connected_accounts SET status='disconnected', updated_at=now()
		WHERE id=$1 AND user_id=$2 RETURNING email`, accountID, userID).Scan(&email)
	if errors.Is(err, pgx.ErrNoRows) {
		return errAccountNotFound
	}
	if err != nil {
		return err
	}
	// the credentials are wiped (ciphertext deleted), not just flagged
	if _, err := tx.Exec(ctx, `DELETE FROM oauth_credentials WHERE account_id=$1 AND user_id=$2`, accountID, userID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE sync_runs SET status='cancelled', updated_at=now() WHERE account_id=$1 AND user_id=$2 AND status IN ('queued','running','paused')`, accountID, userID); err != nil {
		return err
	}
	if deleteData {
		if _, err := tx.Exec(ctx, `DELETE FROM email_references WHERE account_id=$1 AND user_id=$2`, accountID, userID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sync_checkpoints WHERE account_id=$1 AND user_id=$2`, accountID, userID); err != nil {
			return err
		}
	}
	if err := outbox.Emit(ctx, tx, producerName, events.TopicEmail, userID.String(), corr.From(ctx),
		&eventsv1.AccountDisconnected{AccountId: accountID.String(), DeleteData: deleteData}); err != nil {
		return err
	}
	if err := emitStatus(ctx, tx, userID, accountID, email, "disconnected"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// markExpired flips an active account to expired (authorization lost) and announces it once.
func (s *Service) markExpired(ctx context.Context, tx pg.DBTX, accountID uuid.UUID) error {
	var userID uuid.UUID
	var email string
	err := tx.QueryRow(ctx, `UPDATE connected_accounts SET status='expired', updated_at=now() WHERE id=$1 AND status='active' RETURNING user_id, email`, accountID).Scan(&userID, &email)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return emitStatus(ctx, tx, userID, accountID, email, "expired")
}

func (s *Service) expireAccount(ctx context.Context, accountID uuid.UUID) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := s.markExpired(ctx, tx, accountID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
