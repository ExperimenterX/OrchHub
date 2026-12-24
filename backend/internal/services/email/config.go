package email

import (
	"errors"
	"net/url"
	"strings"
	"time"

	"orchhub/internal/platform/config"
)

// Config is the Email Integration Service configuration (environment variables).
type Config struct {
	config.Common

	GmailProvider      string // google | fake
	GoogleClientID     string // PLACEHOLDER until real OAuth credentials are supplied
	GoogleClientSecret string
	GoogleAuthURL      string // optional override of Google's authorization endpoint (tests)
	GoogleTokenURL     string // optional override of Google's token endpoint (tests)
	PublicURL          string // Gmail OAuth redirect = PublicURL + /auth/gmail/callback (the gateway serves it)
	GoogleJWKSURL      string // Google signing keys used to verify the ID token of the Gmail consent
	GoogleIssuer       string
	TokenEncKey        string // base64 of 32 random bytes (AES-256-GCM)
	TokenEncKeyVersion int    // version of TOKEN_ENC_KEY recorded next to ciphertext (default 1, or 2 when a previous key is set)
	TokenEncKeyPrev    string // optional previous key, decrypt-only (rotation)
	TokenEncKeyPrevVer int    // version of the previous key (default TOKEN_ENC_KEY_VERSION-1)
	Env                string // ENV=production forbids the fake provider
	AllowInsecureDev   bool   // test-only override (ALLOW_INSECURE_DEV_AUTH_FOR_TESTS)

	WorkerConcurrency int           // sync runs executed in parallel
	PollInterval      time.Duration // how often due sync runs are claimed
}

// GmailRedirectPath is the gateway route Google redirects back to after the mailbox-read consent.
const GmailRedirectPath = "/auth/gmail/callback"

func LoadConfig() Config {
	c := Config{
		Common:             config.LoadCommon("email", "integrations"),
		GmailProvider:      config.Str("GMAIL_PROVIDER", "google"),
		GoogleClientID:     config.Str("GOOGLE_CLIENT_ID", "REPLACE_ME_GOOGLE_CLIENT_ID"),
		GoogleClientSecret: config.Str("GOOGLE_CLIENT_SECRET", "REPLACE_ME_GOOGLE_CLIENT_SECRET"),
		GoogleAuthURL:      config.Str("GOOGLE_AUTH_URL", ""),
		GoogleTokenURL:     config.Str("GOOGLE_TOKEN_URL", ""),
		PublicURL:          config.Str("PUBLIC_URL", "http://localhost:8080"),
		GoogleJWKSURL:      config.Str("GOOGLE_JWKS_URL", "https://www.googleapis.com/oauth2/v3/certs"),
		GoogleIssuer:       config.Str("GOOGLE_ISSUER", "https://accounts.google.com"),
		TokenEncKey:        config.Str("TOKEN_ENC_KEY", ""),
		TokenEncKeyPrev:    config.Str("TOKEN_ENC_KEY_PREVIOUS", ""),
		Env:                strings.ToLower(config.Str("ENV", "")),
		AllowInsecureDev:   config.Bool("ALLOW_INSECURE_DEV_AUTH_FOR_TESTS", false),
		WorkerConcurrency:  config.Int("WORKER_CONCURRENCY", 4),
		PollInterval:       time.Duration(config.Int("POLL_INTERVAL_MS", 500)) * time.Millisecond,
	}
	def := 1
	if c.TokenEncKeyPrev != "" {
		def = 2
	}
	c.TokenEncKeyVersion = config.Int("TOKEN_ENC_KEY_VERSION", def)
	c.TokenEncKeyPrevVer = config.Int("TOKEN_ENC_KEY_PREVIOUS_VERSION", c.TokenEncKeyVersion-1)
	return c
}

// FakeProviderGuard fails closed: the synthetic mailbox (and passwordless dev accounts) must never run where it is
// reachable by others - refused when ENV=production or PUBLIC_URL is not a localhost / 127.0.0.1 / *.local origin.
func (c Config) FakeProviderGuard() error {
	if c.GmailProvider != "fake" || c.AllowInsecureDev {
		return nil
	}
	if c.Env == "production" || c.Env == "prod" {
		return errors.New("GMAIL_PROVIDER=fake is not allowed when ENV=production; set GMAIL_PROVIDER=google")
	}
	u, err := url.Parse(c.PublicURL)
	if err != nil || u.Hostname() == "" || !loopbackHost(u.Hostname()) {
		return errors.New("GMAIL_PROVIDER=fake is not allowed with a non-local PUBLIC_URL; set GMAIL_PROVIDER=google or use a localhost PUBLIC_URL")
	}
	return nil
}

func loopbackHost(h string) bool {
	h = strings.ToLower(strings.Trim(h, "[]"))
	return h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".localhost")
}

func (c Config) GoogleConfigured() bool {
	return c.GoogleClientID != "" && !strings.HasPrefix(c.GoogleClientID, "REPLACE_ME")
}

// DevAccounts reports whether fake accounts may be created (fake provider only).
func (c Config) DevAccounts() bool { return c.GmailProvider == "fake" }
