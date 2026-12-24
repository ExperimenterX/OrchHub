// Package ai is the AI Service: the structured email-processing agent. It owns the `ai` schema, exposes AIService over
// gRPC and runs EmailDiscovered -> agent run (MCP tools -> Application Service gRPC) -> EmailProcessing* over Kafka.
package ai

import (
	"context"
	"embed"
	"fmt"
	"log/slog"

	aiv1 "orchhub/internal/gen/aiv1"
	applicationv1 "orchhub/internal/gen/applicationv1"
	emailv1 "orchhub/internal/gen/emailv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/grpcx"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/ai/agent"
	"orchhub/internal/services/ai/extract"
	"orchhub/internal/services/ai/mcptools"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// Setup wires the service; it does not block.
func Setup(ctx context.Context, a *runtime.App) error {
	cfg := LoadConfig()
	if err := cfg.Validate(); err != nil {
		return err
	}
	ex, err := extract.New(cfg.LLM)
	if err != nil {
		return fmt.Errorf("llm: %w", err)
	}
	if err := ex.Ready(); err != nil {
		a.Log.Warn("extraction disabled until configured", "reason", err.Error())
	}

	pool, err := pg.Connect(ctx, cfg.DatabaseURL, cfg.Schema)
	if err != nil {
		return fmt.Errorf("db connect: %w", err)
	}
	a.Cleanup(pool.Close)
	if err := pg.Migrate(ctx, pool, cfg.Schema, migrationsFS, "migrations"); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	a.Ready("db", pool.Ping)

	producer, err := kafkax.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	a.Cleanup(producer.Close)
	a.Ready("kafka", producer.Ping)

	emailConn, err := grpcx.Dial(cfg.EmailAddr)
	if err != nil {
		return err
	}
	a.Cleanup(func() { emailConn.Close() })
	a.Ready("email", func(c context.Context) error { return grpcx.Check(c, emailConn) })

	appConn, err := grpcx.Dial(cfg.ApplicationAddr)
	if err != nil {
		return err
	}
	a.Cleanup(func() { appConn.Close() })
	a.Ready("application", func(c context.Context) error { return grpcx.Check(c, appConn) })

	// The agent: model + MCP tools backed by Application Service gRPC (the single write path for application data).
	caller, err := mcptools.Connect(ctx, mcptools.New(applicationv1.NewApplicationServiceClient(appConn)))
	if err != nil {
		return fmt.Errorf("mcp: %w", err)
	}
	var model agent.Model
	switch cfg.ModelMode {
	case "llm":
		if model, err = agent.NewLLM(cfg.LLM); err != nil {
			return fmt.Errorf("llm: %w", err)
		}
	default:
		model = &agent.Scripted{X: extract.Heuristic{}}
		a.Log.Warn("AI_MODEL_MODE=scripted: deterministic planner, no external model")
	}
	if l, ok := model.(*agent.LLM); ok {
		l.MaxTokens, l.Timeout = cfg.MaxOutputTokens, cfg.ModelTimeout
	}
	ag := &agent.Agent{Model: model, Tools: caller, MaxSteps: cfg.AgentMaxSteps, TokenBudget: cfg.AgentRunTokenBudget, Log: a.Log,
		ToolLimits: &mcptools.Limits{MaxCalls: cfg.AgentMaxToolCalls, MaxCreates: cfg.AgentMaxCreates, MaxMutationsPerApp: cfg.AgentMaxMutationsPerApp},
		Input:      agent.InputLimits{MaxBodyChars: cfg.MaxEmailChars, MaxSubjectChars: cfg.MaxSubjectChars, MaxFromChars: cfg.MaxFromChars}}
	if err := ag.Ready(); err != nil {
		a.Log.Warn("processing disabled until configured", "reason", err.Error())
	}

	srv := grpcx.NewServer(cfg.GRPCAddr, a.Log)
	aiv1.RegisterAIServiceServer(srv.Server, &GRPC{Extractor: ex, Provider: cfg.LLM.LLMProvider})
	a.Go("grpc", srv.Run)

	pipe := &Pipeline{Pool: pool, Email: emailv1.NewEmailIntegrationServiceClient(emailConn), Agent: ag, Log: a.Log}
	a.Go("outbox", (&outbox.Relay{Pool: pool, Producer: producer, Log: a.Log, Retain: outbox.RetentionFromEnv()}).Run)

	n := max(cfg.Concurrency, 1)
	store := messaging.NewStore(pool)
	for i := 0; i < n; i++ { // consumers in one group share partitions; durable retries + inbox keep handling idempotent
		c := &kafkax.Consumer{Brokers: cfg.KafkaBrokers, Group: consumerName,
			Topics:  []string{events.TopicEmail, events.TopicGateway},
			Handler: pipe.Handle, Store: store, Policy: kafkax.PolicyFromEnv(), OnTerminal: pipe.SettleTerminal, Log: slog.With("consumer", i)}
		a.Ready(fmt.Sprintf("consumer-%d", i), c.Check)
		a.Go(fmt.Sprintf("consumer-%d", i), c.Run)
	}
	return nil
}
