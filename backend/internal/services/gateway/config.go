// Package gateway is the API Gateway service: GraphQL + WebSocket + auth (identity module) for the browser,
// gRPC to the domain services, Kafka consumption for realtime notifications. It owns the `identity` schema.
package gateway

import (
	"errors"
	"net/url"
	"strings"
	"time"

	"orchhub/internal/platform/config"
)

type Config struct {
	config.Common
	HTTPAddr           string
	OrchestrationAddr  string
	EmailAddr          string
	ApplicationAddr    string
	DevAuth            bool
	PublicURL          string
	FrontendOrigin     string
	GoogleClientID     string
	GoogleClientSecret string
	GoogleAuthURL      string
	GoogleTokenURL     string
	GoogleIssuer       string
	GoogleJWKSURL      string
	Env                string // ENV=production forces the dev-auth guard
	AllowInsecureDev   bool   // test-only override of the dev-auth guard (ALLOW_INSECURE_DEV_AUTH_FOR_TESTS)
	SessionTTL         time.Duration
	SessionIdle        time.Duration
	GraphQLMaxDepth    int
	GraphQLMaxPageSize int
}

func LoadConfig() Config {
	return Config{
		Common:             config.LoadCommon("gateway", "identity"),
		HTTPAddr:           config.Str("HTTP_ADDR", ":8080"),
		OrchestrationAddr:  config.Str("ORCHESTRATION_ADDR", "orchestration:9000"),
		EmailAddr:          config.Str("EMAIL_ADDR", "email:9000"),
		ApplicationAddr:    config.Str("APPLICATION_ADDR", "application:9000"),
		DevAuth:            config.Bool("DEV_AUTH", false),
		PublicURL:          config.Str("PUBLIC_URL", "http://localhost:8080"),
		FrontendOrigin:     config.Str("FRONTEND_ORIGIN", "http://localhost:5173"),
		GoogleClientID:     config.Str("GOOGLE_CLIENT_ID", "REPLACE_ME_GOOGLE_CLIENT_ID"),
		GoogleClientSecret: config.Str("GOOGLE_CLIENT_SECRET", "REPLACE_ME_GOOGLE_CLIENT_SECRET"),
		GoogleAuthURL:      config.Str("GOOGLE_AUTH_URL", "https://accounts.google.com/o/oauth2/v2/auth"),
		GoogleTokenURL:     config.Str("GOOGLE_TOKEN_URL", "https://oauth2.googleapis.com/token"),
		GoogleIssuer:       config.Str("GOOGLE_ISSUER", "https://accounts.google.com"),
		GoogleJWKSURL:      config.Str("GOOGLE_JWKS_URL", "https://www.googleapis.com/oauth2/v3/certs"),
		Env:                strings.ToLower(config.Str("ENV", "")),
		AllowInsecureDev:   config.Bool("ALLOW_INSECURE_DEV_AUTH_FOR_TESTS", false),
		SessionTTL:         time.Duration(config.Int("SESSION_TTL_HOURS", 168)) * time.Hour,
		SessionIdle:        time.Duration(config.Int("SESSION_IDLE_HOURS", 72)) * time.Hour,
		GraphQLMaxDepth:    config.Int("GRAPHQL_MAX_DEPTH", 8),
		GraphQLMaxPageSize: config.Int("GRAPHQL_MAX_PAGE_SIZE", 200),
	}
}

func (c Config) GoogleConfigured() bool {
	return c.GoogleClientID != "" && !strings.HasPrefix(c.GoogleClientID, "REPLACE_ME") &&
		c.GoogleClientSecret != "" && !strings.HasPrefix(c.GoogleClientSecret, "REPLACE_ME")
}

// Secure reports whether session cookies must carry the Secure attribute (PUBLIC_URL is https).
func (c Config) Secure() bool { return strings.HasPrefix(strings.ToLower(c.PublicURL), "https://") }

// RemoteHTTPS is true when PUBLIC_URL is https and not localhost (used to warn about DEV_AUTH).
func (c Config) RemoteHTTPS() bool {
	u, err := url.Parse(c.PublicURL)
	if err != nil || u.Scheme != "https" {
		return false
	}
	h := u.Hostname()
	return h != "localhost" && h != "127.0.0.1"
}

// loopbackHost reports whether h is a local-development host.
func loopbackHost(h string) bool {
	h = strings.ToLower(strings.Trim(h, "[]"))
	return h == "localhost" || h == "127.0.0.1" || h == "::1" || strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".localhost")
}

// DevAuthGuard fails closed: the passwordless dev login must never run where it is reachable by others. It is
// refused when ENV=production or when PUBLIC_URL is not a localhost / 127.0.0.1 / *.local origin.
func (c Config) DevAuthGuard() error {
	if !c.DevAuth || c.AllowInsecureDev {
		return nil
	}
	if c.Env == "production" || c.Env == "prod" {
		return errors.New("DEV_AUTH=true is not allowed when ENV=production (anyone could sign in as any email); set DEV_AUTH=false")
	}
	u, err := url.Parse(c.PublicURL)
	if err != nil || u.Hostname() == "" || !loopbackHost(u.Hostname()) {
		return errors.New("DEV_AUTH=true is not allowed with a non-local PUBLIC_URL (anyone could sign in as any email); set DEV_AUTH=false or use a localhost PUBLIC_URL")
	}
	return nil
}

func (c Config) Validate() error {
	if c.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	if err := c.DevAuthGuard(); err != nil {
		return err
	}
	if c.SessionTTL <= 0 || c.SessionIdle <= 0 {
		return errors.New("SESSION_TTL_HOURS and SESSION_IDLE_HOURS must be positive")
	}
	return nil
}
