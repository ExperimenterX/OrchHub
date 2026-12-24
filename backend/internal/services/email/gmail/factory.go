package gmail

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"orchhub/internal/services/email/crypto"
)

// Factory resolves a connected account into a Client. OAuth tokens are decrypted here, inside the
// backend only: they are never returned over GraphQL, WebSocket, MCP, or sent to an LLM.
type Factory interface {
	ForAccount(ctx context.Context, accountID uuid.UUID) (Client, error)
}

// OAuthConfig builds the Google OAuth2 config for Gmail READ authorization (shared by the auth flow and the token
// refresher). authURL/tokenURL override Google's endpoints (tests); empty = Google.
func OAuthConfig(clientID, secret, redirect, authURL, tokenURL string) *oauth2.Config {
	ep := google.Endpoint
	if authURL != "" {
		ep.AuthURL = authURL
	}
	if tokenURL != "" {
		ep.TokenURL = tokenURL
	}
	return &oauth2.Config{
		ClientID: clientID, ClientSecret: secret, RedirectURL: redirect,
		Endpoint: ep,
		// Read-only Gmail access + the verified address of the mailbox. NEVER gmail.modify/compose/send.
		// (Google sign-in/identity is a separate flow in the gateway and requests no mailbox scope.)
		Scopes: []string{"openid", "email", "https://www.googleapis.com/auth/gmail.readonly"},
	}
}

// GoogleFactory resolves accounts to Gmail REST clients. Tokens are decrypted here only; refreshes are serialised per
// account (in-process mutex + a row lock, so several replicas never race) and a rotated refresh token is persisted
// encrypted, atomically with the new access token and the key version.
type GoogleFactory struct {
	Pool *pgxpool.Pool
	Box  *crypto.Box
	Conf *oauth2.Config
	HTTP *http.Client     // optional client for the refresh call (tests)
	Now  func() time.Time // test hook

	locks sync.Map // account id -> *sync.Mutex
}

// refreshSkew: a token that expires within this window is refreshed first.
const refreshSkew = time.Minute

func (f *GoogleFactory) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

func (f *GoogleFactory) ForAccount(ctx context.Context, id uuid.UUID) (Client, error) {
	var status string
	err := f.Pool.QueryRow(ctx, `SELECT status FROM connected_accounts WHERE id=$1`, id).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status != "active" {
		return nil, ErrAuth
	}
	return NewGoogle(&accountSource{f: f, id: id}), nil
}

type credRow struct {
	encA, encR []byte
	expiry     *time.Time
	keyVersion int
}

// accountSource is the oauth2.TokenSource of one account (a fresh one per client; state lives in the database).
type accountSource struct {
	f  *GoogleFactory
	id uuid.UUID
}

func (f *GoogleFactory) tokenFrom(c credRow) (*oauth2.Token, error) {
	tok := &oauth2.Token{TokenType: "Bearer"}
	if len(c.encA) > 0 {
		b, err := f.Box.OpenV(c.encA, c.keyVersion)
		if err != nil {
			return nil, err
		}
		tok.AccessToken = string(b)
	}
	if len(c.encR) > 0 {
		b, err := f.Box.OpenV(c.encR, c.keyVersion)
		if err != nil {
			return nil, err
		}
		tok.RefreshToken = string(b)
	}
	if c.expiry != nil {
		tok.Expiry = *c.expiry
	}
	return tok, nil
}

func (f *GoogleFactory) fresh(t *oauth2.Token) bool {
	return t.AccessToken != "" && !t.Expiry.IsZero() && t.Expiry.After(f.now().Add(refreshSkew))
}

func (a *accountSource) Token() (*oauth2.Token, error) {
	f := a.f
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var c credRow
	err := f.Pool.QueryRow(ctx, `SELECT enc_access, enc_refresh, token_expiry, key_version FROM oauth_credentials WHERE account_id=$1`, a.id).
		Scan(&c.encA, &c.encR, &c.expiry, &c.keyVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAuth // no credentials (disconnected / never authorised)
	}
	if err != nil {
		return nil, err
	}
	tok, err := f.tokenFrom(c)
	if err != nil {
		return nil, err
	}
	if f.fresh(tok) {
		return tok, nil
	}
	return a.refresh(ctx)
}

// refresh renews the access token. Single flight per account: the in-process mutex serialises this replica and
// SELECT ... FOR UPDATE serialises replicas; whoever waits re-reads the row and reuses the winner's token.
func (a *accountSource) refresh(ctx context.Context) (*oauth2.Token, error) {
	f := a.f
	mu, _ := f.locks.LoadOrStore(a.id, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
	defer mu.(*sync.Mutex).Unlock()

	tx, err := f.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var c credRow
	err = tx.QueryRow(ctx, `SELECT enc_access, enc_refresh, token_expiry, key_version FROM oauth_credentials WHERE account_id=$1 FOR UPDATE`, a.id).
		Scan(&c.encA, &c.encR, &c.expiry, &c.keyVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAuth
	}
	if err != nil {
		return nil, err
	}
	cur, err := f.tokenFrom(c)
	if err != nil {
		return nil, err
	}
	if f.fresh(cur) { // another worker/replica refreshed while we waited
		return cur, nil
	}
	if cur.RefreshToken == "" {
		return nil, ErrAuth // authorised without offline access: reauthorisation is the only way out
	}
	rctx := ctx
	if f.HTTP != nil {
		rctx = context.WithValue(ctx, oauth2.HTTPClient, f.HTTP)
	}
	// A token with only a refresh token is "expired", so the token source performs exactly one refresh request.
	nt, err := f.Conf.TokenSource(rctx, &oauth2.Token{RefreshToken: cur.RefreshToken}).Token()
	if err != nil {
		return nil, err // *oauth2.RetrieveError (invalid_grant => revoked/expired) is mapped to ErrAuth by the client
	}
	refresh := cur.RefreshToken
	if nt.RefreshToken != "" {
		refresh = nt.RefreshToken // Google rotated the refresh token: persist the new one
	}
	encA, err := f.Box.Seal([]byte(nt.AccessToken))
	if err != nil {
		return nil, err
	}
	encR, err := f.Box.Seal([]byte(refresh))
	if err != nil {
		return nil, err
	}
	// access token, refresh token, expiry and key version change together or not at all
	if _, err := tx.Exec(ctx, `UPDATE oauth_credentials SET enc_access=$2, enc_refresh=$3, token_expiry=$4, key_version=$5, updated_at=now() WHERE account_id=$1`,
		a.id, encA, encR, nt.Expiry, f.Box.Version()); err != nil {
		return nil, fmt.Errorf("persist refreshed credentials: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("persist refreshed credentials: %w", err)
	}
	return &oauth2.Token{AccessToken: nt.AccessToken, RefreshToken: refresh, Expiry: nt.Expiry, TokenType: "Bearer"}, nil
}

// RewrapCredentials re-seals every stored credential that was sealed under another key version with the current key
// (used after a key rotation; needs TOKEN_ENC_KEY_PREVIOUS to read the old rows). Returns the number rewrapped.
func RewrapCredentials(ctx context.Context, pool *pgxpool.Pool, box *crypto.Box) (int, error) {
	rows, err := pool.Query(ctx, `SELECT account_id FROM oauth_credentials WHERE key_version <> $1`, box.Version())
	if err != nil {
		return 0, err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	n := 0
	for _, id := range ids {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return n, err
		}
		var encA, encR []byte
		var ver int
		err = tx.QueryRow(ctx, `SELECT enc_access, enc_refresh, key_version FROM oauth_credentials WHERE account_id=$1 AND key_version <> $2 FOR UPDATE`, id, box.Version()).
			Scan(&encA, &encR, &ver)
		if errors.Is(err, pgx.ErrNoRows) {
			tx.Rollback(ctx)
			continue
		}
		if err != nil {
			tx.Rollback(ctx)
			return n, err
		}
		reseal := func(in []byte) ([]byte, error) {
			if len(in) == 0 {
				return in, nil
			}
			plain, err := box.OpenV(in, ver)
			if err != nil {
				return nil, err
			}
			return box.Seal(plain)
		}
		na, err1 := reseal(encA)
		nr, err2 := reseal(encR)
		if err1 != nil || err2 != nil {
			tx.Rollback(ctx)
			return n, errors.New("rewrap: credential cannot be opened with the configured keys")
		}
		if _, err := tx.Exec(ctx, `UPDATE oauth_credentials SET enc_access=$2, enc_refresh=$3, key_version=$4, updated_at=now() WHERE account_id=$1`, id, na, nr, box.Version()); err != nil {
			tx.Rollback(ctx)
			return n, err
		}
		if err := tx.Commit(ctx); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// FakeFactory hands out one in-memory mailbox per account (dev/test mode).
type FakeFactory struct {
	mu    sync.Mutex
	boxes map[uuid.UUID]*Fake
	Seed  func(email string) []Message
}

func NewFakeFactory() *FakeFactory { return &FakeFactory{boxes: map[uuid.UUID]*Fake{}} }

func (f *FakeFactory) Box(id uuid.UUID, email string) *Fake {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.boxes[id]
	if !ok {
		b = NewFake(email)
		if f.Seed != nil {
			for _, m := range f.Seed(email) {
				b.Add(m)
			}
		}
		f.boxes[id] = b
	}
	return b
}

// Deliver adds a message to the account's fake mailbox AFTER creation (simulates new mail arriving; the next
// incremental run sees it through the history cursor). Used by tests and local demos.
func (f *FakeFactory) Deliver(id uuid.UUID, email string, m Message) { f.Box(id, email).Add(m) }

func (f *FakeFactory) ForAccount(ctx context.Context, id uuid.UUID) (Client, error) {
	f.mu.Lock()
	b, ok := f.boxes[id]
	f.mu.Unlock()
	if ok {
		return b, nil
	}
	return f.Box(id, "fake@example.com"), nil
}
