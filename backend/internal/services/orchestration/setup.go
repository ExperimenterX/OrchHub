package orchestration

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"time"

	"orchhub/internal/gen/aiv1"
	"orchhub/internal/gen/emailv1"
	pb "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/grpcx"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/platform/runtime"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Setup wires the service. It does not block.
func Setup(ctx context.Context, a *runtime.App) error {
	cfg := LoadConfig()
	if cfg.DatabaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	pool, err := pg.Connect(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return err
	}
	a.Cleanup(pool.Close)
	mctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := pg.Migrate(mctx, pool, cfg.Schema, migrationsFS, "migrations"); err != nil {
		return err
	}

	emailConn, err := grpcx.Dial(cfg.EmailAddr)
	if err != nil {
		return err
	}
	aiConn, err := grpcx.Dial(cfg.AIAddr)
	if err != nil {
		return err
	}
	a.Cleanup(func() { emailConn.Close(); aiConn.Close() })
	svc := &Service{Pool: pool, Email: emailv1.NewEmailIntegrationServiceClient(emailConn), AI: aiv1.NewAIServiceClient(aiConn)}

	producer, err := kafkax.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	a.Cleanup(producer.Close)

	a.Ready("db", pool.Ping)
	a.Ready("kafka", producer.Ping)
	a.Ready("email", func(c context.Context) error { return grpcx.Check(c, emailConn) })
	a.Ready("ai", func(c context.Context) error { return grpcx.Check(c, aiConn) })

	srv := grpcx.NewServer(cfg.GRPCAddr, a.Log)
	pb.RegisterOrchestrationServiceServer(srv.Server, &Server{S: svc})
	a.Go("grpc", srv.Run)
	a.Go("outbox", (&outbox.Relay{Pool: pool, Producer: producer, Log: a.Log, Retain: outbox.RetentionFromEnv()}).Run)
	orchConsumer := &kafkax.Consumer{Brokers: cfg.KafkaBrokers, Group: consumer, Topics: ConsumedTopics,
		Handler: svc.HandleEvent, Store: messaging.NewStore(pool), Policy: kafkax.PolicyFromEnv(), Log: a.Log}
	a.Ready("consumer", orchConsumer.Check)
	a.Go("consumer", orchConsumer.Run)
	svc.Infra = []InfraCheck{
		{Name: "kafka", Check: producer.Ping},
		{Name: "email", Check: func(c context.Context) error { return grpcx.Check(c, emailConn) }},
		{Name: "ai", Check: func(c context.Context) error { return grpcx.Check(c, aiConn) }},
		{Name: "outbox", Check: func(c context.Context) error { // events we cannot publish mean nothing downstream can progress
			var age float64
			if err := pool.QueryRow(c, `SELECT COALESCE(EXTRACT(EPOCH FROM now()-min(created_at)),0) FROM outbox WHERE published_at IS NULL AND dead_at IS NULL`).Scan(&age); err != nil {
				return err
			}
			if age > 90 {
				return fmt.Errorf("oldest unpublished event is %ds old", int(age))
			}
			return nil
		}},
	}
	svc.TopicIDs = func(c context.Context) (map[string]string, error) { return producer.TopicIDs(c, events.AllTopics) }
	ret := outbox.RetentionFromEnv()
	a.Go("scheduler", func(c context.Context) error {
		t := time.NewTicker(cfg.SchedulerInterval)
		defer t.Stop()
		w := time.NewTicker(time.Minute)
		defer w.Stop()
		hk := time.NewTicker(10 * time.Minute)
		defer hk.Stop()
		for {
			select {
			case <-c.Done():
				return nil
			case <-t.C:
				if n, err := svc.ScheduleDue(c); err != nil {
					a.Log.Error("scheduler", "err", err)
				} else if n > 0 {
					a.Log.Info("scheduled incremental executions", "count", n)
				}
			case <-w.C: // maintenance: infra check, reconcile, stall watchdog
				svc.Tick(c, a.Log, cfg.StallAfter, cfg.ReconcileGrace)
			case <-hk.C:
				svc.Housekeep(c, ret.Inbox)
			}
		}
	})
	return nil
}
