package application

import (
	"context"
	"embed"

	"orchhub/internal/gen/applicationv1"
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/grpcx"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/platform/runtime"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Setup wires the Application Service. It does not block; components are supervised by runtime.Run.
func Setup(ctx context.Context, a *runtime.App) error {
	cfg := LoadConfig()
	if err := config.Require(map[string]string{"DATABASE_URL": cfg.DatabaseURL}); err != nil {
		return err
	}
	pool, err := pg.Connect(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return err
	}
	a.Cleanup(pool.Close)
	if err := pg.Migrate(ctx, pool, cfg.Schema, migrationsFS, "migrations"); err != nil {
		return err
	}
	a.Ready("db", pool.Ping)

	producer, err := kafkax.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	a.Cleanup(producer.Close)
	a.Ready("kafka", producer.Ping)

	store := &Store{Pool: pool, MaxPageSize: cfg.MaxPageSize}

	srv := grpcx.NewServer(cfg.GRPCAddr, a.Log)
	applicationv1.RegisterApplicationServiceServer(srv.Server, &Server{Store: store, Log: a.Log})
	a.Go("grpc", srv.Run)

	relay := &outbox.Relay{Pool: pool, Producer: producer, Log: a.Log, Retain: outbox.RetentionFromEnv()}
	a.Go("outbox-relay", relay.Run)

	h := &Handlers{Pool: pool, Log: a.Log}
	consumer := &kafkax.Consumer{Brokers: cfg.KafkaBrokers, Group: consumerName, Topics: consumedTopics, Handler: h.Handle, Store: messaging.NewStore(pool), Policy: kafkax.PolicyFromEnv(), Log: a.Log}
	a.Ready("consumer", consumer.Check)
	a.Go("kafka-consumer", consumer.Run)
	return nil
}
