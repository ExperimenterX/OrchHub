package gateway

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"google.golang.org/grpc"

	applicationv1 "orchhub/internal/gen/applicationv1"
	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	orchestrationv1 "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/grpcx"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/graph"
	"orchhub/internal/services/gateway/httpapi"
	"orchhub/internal/services/gateway/notify"
	"orchhub/internal/services/gateway/ws"
)

// Setup wires the gateway. It does not block; components are supervised by platform/runtime.
func Setup(ctx context.Context, a *runtime.App) error {
	cfg := LoadConfig()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if cfg.DevAuth {
		a.Log.Warn("DEV_AUTH=true: dev login endpoints are enabled (never use in production)")
	}
	if !cfg.GoogleConfigured() {
		a.Log.Warn("Google sign-in is not configured (GOOGLE_CLIENT_ID/GOOGLE_CLIENT_SECRET are placeholders); /auth/google/start returns 501")
	}

	pool, err := pg.Connect(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return fmt.Errorf("db connect: %w", err)
	}
	a.Cleanup(pool.Close)
	// the database may still be starting (compose): retry migrations for a while
	var merr error
	for i := 0; i < 15; i++ {
		if merr = pg.Migrate(ctx, pool, cfg.Schema, Migrations, "migrations"); merr == nil {
			break
		}
		a.Log.Warn("migrate failed, retrying", "err", merr.Error())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if merr != nil {
		return fmt.Errorf("migrate: %w", merr)
	}
	a.Ready("db", pool.Ping)

	// gRPC peers (lazy connections: the gateway starts even when a peer is down; readiness reflects it)
	var conns []*grpc.ClientConn
	dial := func(name, addr string) (*grpc.ClientConn, error) {
		cc, err := grpcx.Dial(addr)
		if err != nil {
			return nil, fmt.Errorf("dial %s: %w", name, err)
		}
		conns = append(conns, cc)
		a.Ready(name, func(ctx context.Context) error { return grpcx.Check(ctx, cc) })
		return cc, nil
	}
	orchConn, err := dial("orchestration", cfg.OrchestrationAddr)
	if err != nil {
		return err
	}
	emailConn, err := dial("email", cfg.EmailAddr)
	if err != nil {
		return err
	}
	appConn, err := dial("application", cfg.ApplicationAddr)
	if err != nil {
		return err
	}
	a.Cleanup(func() {
		for _, c := range conns {
			c.Close()
		}
	})
	orchC := orchestrationv1.NewOrchestrationServiceClient(orchConn)
	emailC := emailv1.NewEmailIntegrationServiceClient(emailConn)
	appC := applicationv1.NewApplicationServiceClient(appConn)

	authSvc := &auth.Service{
		Cfg: auth.Config{DevAuth: cfg.DevAuth, PublicURL: cfg.PublicURL, FrontendOrigin: cfg.FrontendOrigin, Secure: cfg.Secure(),
			GoogleClientID: cfg.GoogleClientID, GoogleClientSecret: cfg.GoogleClientSecret, GoogleAuthURL: cfg.GoogleAuthURL,
			GoogleTokenURL: cfg.GoogleTokenURL, GoogleIssuer: cfg.GoogleIssuer, GoogleJWKSURL: cfg.GoogleJWKSURL, SessionTTL: cfg.SessionTTL, SessionIdle: cfg.SessionIdle},
		Pool:  pool,
		Email: emailC,
	}
	root := &graph.Root{Users: authSvc, Orch: orchC, Email: emailC, App: appC, MaxPageSize: cfg.GraphQLMaxPageSize}
	schema, err := graph.NewSchema(root, cfg.GraphQLMaxDepth)
	if err != nil {
		return fmt.Errorf("schema: %w", err)
	}

	// Kafka: outbox relay (UserDataDeletionRequested) + consumer (events -> WebSocket notifications)
	producer, err := kafkax.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return fmt.Errorf("kafka producer: %w", err)
	}
	a.Cleanup(producer.Close)
	a.Ready("kafka", producer.Ping)
	hub := notify.NewHub(pool)
	store := &notify.Store{Pool: pool}
	relay := &outbox.Relay{Pool: pool, Producer: producer, Log: a.Log, Retain: outbox.RetentionFromEnv()}
	consumer := &kafkax.Consumer{
		Brokers: cfg.KafkaBrokers, Group: "gateway", Store: messaging.NewStore(pool), Policy: kafkax.PolicyFromEnv(), Log: a.Log,
		Topics:  []string{events.TopicOrchestration, events.TopicEmail, events.TopicAI, events.TopicApplication},
		Handler: func(ctx context.Context, env *eventsv1.Envelope) error { return store.Apply(ctx, env) },
	}

	h := httpapi.New(httpapi.Deps{FrontendOrigin: cfg.FrontendOrigin, Schema: schema, Auth: authSvc,
		WS: &ws.Handler{Auth: authSvc, Hub: hub, Origin: cfg.FrontendOrigin}})
	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: h, ReadHeaderTimeout: 10 * time.Second}

	a.Go("session-housekeeping", func(ctx context.Context) error {
		t := time.NewTicker(time.Hour)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-t.C:
				authSvc.PurgeExpired(ctx)
			}
		}
	})
	a.Go("notification-hub", hub.Run)
	a.Go("outbox-relay", relay.Run)
	a.Ready("consumer", consumer.Check)
	a.Go("kafka-consumer", consumer.Run)
	a.Go("http", func(ctx context.Context) error {
		go func() {
			<-ctx.Done()
			c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			srv.Shutdown(c)
		}()
		a.Log.Info("gateway listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			return err
		}
		return nil
	})
	return nil
}
