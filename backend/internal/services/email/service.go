// Package email is the Email Integration Service: provider accounts (OAuth, encrypted tokens), mailbox
// access (Gmail, reachable only through an in-process read-only MCP server), mailbox listing for sync runs
// and the EmailIntegrationService gRPC API. It owns the Postgres schema `integrations`.
package email

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"

	"orchhub/internal/platform/events"
	"orchhub/internal/platform/grpcx"
	"orchhub/internal/platform/idtoken"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/email/crypto"
	"orchhub/internal/services/email/gmail"

	emailv1 "orchhub/internal/gen/emailv1"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const (
	producerName = "email"
	consumerName = "email"
)

// Service holds the dependencies shared by the gRPC API, the event consumer and the sync worker.
type Service struct {
	cfg     Config
	pool    *pgxpool.Pool
	box     *crypto.Box
	oauth   *oauth2.Config
	idv     *idtoken.Verifier // verifies the ID token of the Gmail consent (signature, iss, aud, exp)
	factory gmail.Factory
	mail    *gmail.MCPConn
	log     *slog.Logger

	afterEmitBatch func() error // test hook: runs after each committed (non-final) emission batch; an error simulates a crash
}

// New wires the service around an existing pool and Gmail factory (used by Setup and by tests).
func New(ctx context.Context, cfg Config, pool *pgxpool.Pool, box *crypto.Box, factory gmail.Factory, log *slog.Logger) (*Service, error) {
	oauthCfg := gmail.OAuthConfig(cfg.GoogleClientID, cfg.GoogleClientSecret, strings.TrimRight(cfg.PublicURL, "/")+GmailRedirectPath, cfg.GoogleAuthURL, cfg.GoogleTokenURL)
	if factory == nil {
		factory = &gmail.GoogleFactory{Pool: pool, Box: box, Conf: oauthCfg}
	}
	conn, err := gmail.ConnectMCP(ctx, gmail.NewMCPServer(pool, factory))
	if err != nil {
		return nil, fmt.Errorf("mcp: %w", err)
	}
	idv := idtoken.ForGoogle(cfg.GoogleClientID, cfg.GoogleJWKSURL, cfg.GoogleIssuer, nil)
	return &Service{cfg: cfg, pool: pool, box: box, oauth: oauthCfg, idv: idv, factory: factory, mail: conn, log: log}, nil
}

// Setup wires the service; it does not block.
func Setup(ctx context.Context, a *runtime.App) error {
	cfg := LoadConfig()
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	if err := cfg.FakeProviderGuard(); err != nil {
		return err
	}
	if cfg.GmailProvider != "google" && cfg.GmailProvider != "fake" {
		return fmt.Errorf("GMAIL_PROVIDER must be google or fake, got %q", cfg.GmailProvider)
	}
	ephemeralOK := cfg.Dev || cfg.GmailProvider == "fake"
	if cfg.TokenEncKey == "" {
		if !ephemeralOK {
			return errors.New("TOKEN_ENC_KEY is required (base64 of 32 random bytes)")
		}
		b := make([]byte, 32)
		rand.Read(b)
		cfg.TokenEncKey = base64.StdEncoding.EncodeToString(b)
		a.Log.Warn("TOKEN_ENC_KEY not set: using an ephemeral key (dev only; stored tokens are unreadable after restart)")
	}
	box, err := crypto.NewVersioned(cfg.TokenEncKey, cfg.TokenEncKeyVersion, cfg.TokenEncKeyPrev, cfg.TokenEncKeyPrevVer)
	if err != nil {
		return err
	}
	pool, err := pg.Connect(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return fmt.Errorf("db connect: %w", err)
	}
	a.Cleanup(pool.Close)
	if err := pg.Migrate(ctx, pool, cfg.Schema, migrationsFS, "migrations"); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if cfg.GmailProvider == "google" && cfg.TokenEncKeyPrev != "" { // key rotation: move stored credentials to the current key
		n, rerr := gmail.RewrapCredentials(ctx, pool, box)
		if rerr != nil {
			return fmt.Errorf("rewrap credentials: %w", rerr)
		}
		a.Log.Info("token encryption key rotation: credentials re-sealed", "count", n, "key_version", box.Version())
	}

	var factory gmail.Factory
	if cfg.GmailProvider == "fake" {
		ff := gmail.NewFakeFactory()
		ff.Seed = func(string) []gmail.Message { return gmail.SampleMailbox(time.Now()) }
		factory = ff
		a.Log.Warn("GMAIL_PROVIDER=fake: serving a synthetic mailbox")
	}
	svc, err := New(ctx, cfg, pool, box, factory, a.Log)
	if err != nil {
		return err
	}

	prod, err := kafkax.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return fmt.Errorf("kafka producer: %w", err)
	}
	a.Cleanup(prod.Close)

	srv := grpcx.NewServer(cfg.GRPCAddr, a.Log)
	emailv1.RegisterEmailIntegrationServiceServer(srv.Server, &GRPCServer{S: svc})

	a.Ready("db", pool.Ping)
	a.Ready("kafka", prod.Ping)

	a.Go("grpc", srv.Run)
	a.Go("outbox-relay", (&outbox.Relay{Pool: pool, Producer: prod, Log: a.Log, Retain: outbox.RetentionFromEnv()}).Run)
	a.Go("sync-worker", svc.RunWorker)
	consumer := &kafkax.Consumer{
		Brokers: cfg.KafkaBrokers, Group: consumerName, Store: messaging.NewStore(pool), Policy: kafkax.PolicyFromEnv(), OnTerminal: svc.SettleTerminal, Log: a.Log,
		Topics:  []string{events.TopicOrchestration, events.TopicAI, events.TopicGateway},
		Handler: svc.HandleEvent,
	}
	a.Ready("consumer", consumer.Check)
	a.Go("consumer", consumer.Run)
	return nil
}
