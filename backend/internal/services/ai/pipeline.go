package ai

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/metrics"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/services/ai/agent"
	"orchhub/internal/services/ai/extract"
	"orchhub/internal/services/ai/mcptools"
)

const consumerName = "ai"

// Processor is the agent as the pipeline sees it.
type Processor interface {
	Name() string
	Ready() error
	Run(ctx context.Context, run *mcptools.Run, msg extract.Message) (*agent.Result, error)
}

// Pipeline turns EmailDiscovered events into agent runs and EmailProcessing{Started,Completed,Failed} events.
// It never writes application data: the agent does that through the MCP tools (Application Service gRPC).
type Pipeline struct {
	Pool  *pgxpool.Pool
	Email emailv1.EmailIntegrationServiceClient
	Agent Processor
	Log   *slog.Logger
	// Retries are owned by the Kafka consumer (durable, PostgreSQL-backed counter in kafkax). The pipeline only reports
	// success or an error; when the consumer gives up it calls SettleTerminal so the orchestrator is never left waiting.
}

// inboxKey is the inbox consumer key for this delivery. A deliberate dead-letter replay uses its own key so that the
// earlier (failed/settled) delivery of the same event does not swallow it.
func inboxKey(ctx context.Context) string {
	if id := kafkax.ReplayID(ctx); id != "" {
		return consumerName + "#" + id
	}
	return consumerName
}

// Handle is the kafkax.Handler for the service's consumers.
func (p *Pipeline) Handle(ctx context.Context, env *eventsv1.Envelope) error {
	switch m := events.Payload(env).(type) {
	case *eventsv1.EmailDiscovered:
		return p.discovered(ctx, env, m)
	case *eventsv1.UserDataDeletionRequested:
		return p.deleteUser(ctx, env)
	}
	return nil // not for us
}

func (p *Pipeline) deleteUser(ctx context.Context, env *eventsv1.Envelope) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, consumerName, env.EventId)
	if err != nil || !first {
		return err
	}
	for _, q := range []string{
		`DELETE FROM extraction_results WHERE user_id=$1`,
		`DELETE FROM processing_runs WHERE user_id=$1`,
		`DELETE FROM ai_extractions WHERE user_id=$1`, // retired table (001), still honoured for deletion
	} {
		if _, err := tx.Exec(ctx, q, env.UserId); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// scope is the execution context of one discovered email.
type scope struct {
	user, instance, execution, account, accountEmail, message, thread, corr string
	prefilter                                                               bool
	replay                                                                  string // dead-letter replay id ("" = normal delivery)
}

func scopeOf(ctx context.Context, env *eventsv1.Envelope, d *eventsv1.EmailDiscovered) scope {
	s := scope{user: env.UserId, instance: d.InstanceId, execution: d.ExecutionId, account: d.AccountId, accountEmail: d.AccountEmail,
		message: d.MessageId, thread: d.ThreadId, corr: env.CorrelationId, prefilter: d.Prefilter, replay: kafkax.ReplayID(ctx)}
	if s.instance == "" {
		s.instance = env.OrchestratorInstanceId
	}
	if s.execution == "" {
		s.execution = env.ExecutionId
	}
	return s
}

func (s scope) key() string {
	k := "v1"
	if s.execution != "" {
		k = s.execution
	}
	if s.replay != "" {
		k += "#r" + s.replay
	}
	return k
}

func (s scope) sc() events.Scope {
	return events.Scope{InstanceID: s.instance, ExecutionID: s.execution}
}

// finish is the terminal result of one run.
type finish struct {
	outcome, appID, reviewID, model string
	toolCalls                       int
	facts                           map[string]any
	confidence                      float64
	trace                           *agent.Trace // agent telemetry (no email text); nil when no agent ran
	failed                          *eventsv1.EmailProcessingFailed
}

func (p *Pipeline) discovered(ctx context.Context, env *eventsv1.Envelope, d *eventsv1.EmailDiscovered) error {
	// cheap duplicate check so a redelivery never repeats the (paid) model run
	var seen bool
	if err := p.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM inbox WHERE consumer=$1 AND event_id=$2)`, inboxKey(ctx), env.EventId).Scan(&seen); err != nil {
		return err
	}
	if seen {
		return nil
	}
	s := scopeOf(ctx, env, d)
	runID, running, err := p.startRun(ctx, env, s)
	if err != nil {
		return err
	}
	if !running {
		// This (account, message, execution) was already settled by an earlier delivery. A *different* event id for it
		// is a re-drive (reconciliation after a broker outage / data loss): re-announce the recorded outcome so a lost
		// EmailProcessing* event heals; consumers settle each message at most once, so this is harmless otherwise.
		return p.reannounce(ctx, env, s, runID)
	}
	out, err := p.process(ctx, s, runID)
	if err != nil {
		return err // the consumer counts the attempt durably and backs off; SettleTerminal runs when it gives up
	}
	return p.commit(ctx, env, s, runID, out)
}

// reannounce re-emits the terminal lifecycle event of an already settled run (idempotent for every consumer).
func (p *Pipeline) reannounce(ctx context.Context, env *eventsv1.Envelope, s scope, runID uuid.UUID) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, inboxKey(ctx), env.EventId)
	if err != nil || !first {
		return err
	}
	var st, outcome, appID, reviewID, model, errText, kind string
	var perm bool
	var calls int
	err = tx.QueryRow(ctx, `SELECT status, COALESCE(outcome,''), COALESCE(application_id::text,''), COALESCE(review_item_id::text,''), COALESCE(tool_calls,0),
		COALESCE(model,''), COALESCE(error,''), COALESCE(failure_kind,''), COALESCE(failure_permanent,false) FROM processing_runs WHERE id=$1`, runID).
		Scan(&st, &outcome, &appID, &reviewID, &calls, &model, &errText, &kind, &perm)
	if err != nil {
		return err
	}
	switch st {
	case "completed":
		err = outbox.EmitScoped(ctx, tx, consumerName, events.TopicAI, s.user, s.corr, s.sc(), &eventsv1.EmailProcessingCompleted{
			RunId: runID.String(), ExecutionId: s.execution, InstanceId: s.instance, AccountId: s.account, MessageId: s.message,
			Outcome: outcome, ApplicationId: appID, ReviewItemId: reviewID, ToolCalls: int32(calls), Model: model})
	case "failed":
		if kind == "" {
			kind = "application"
		}
		err = outbox.EmitScoped(ctx, tx, consumerName, events.TopicAI, s.user, s.corr, s.sc(), &eventsv1.EmailProcessingFailed{
			RunId: runID.String(), ExecutionId: s.execution, InstanceId: s.instance, AccountId: s.account, MessageId: s.message,
			Reason: truncate(errText, 500), Kind: kind, Permanent: perm})
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// SettleTerminal is the kafkax OnTerminal hook: the consumer gave up on an EmailDiscovered event (retries exhausted or a
// permanent error), so the message is settled as failed and the orchestrator can finish the execution. Idempotent.
func (p *Pipeline) SettleTerminal(ctx context.Context, env *eventsv1.Envelope, t kafkax.Terminal) error {
	d, ok := events.Payload(env).(*eventsv1.EmailDiscovered)
	if !ok {
		return nil // nothing is waiting on other event types
	}
	s := scopeOf(ctx, env, d)
	runID, running, err := p.startRun(ctx, env, s)
	if err != nil {
		return err
	}
	if !running {
		return p.reannounce(ctx, env, s, runID)
	}
	kind := "llm"
	var te *agent.TransientError
	switch {
	case errors.As(t.Cause, &te):
		kind = "application"
	case status.Code(t.Cause) != codes.Unknown:
		kind = "provider"
	}
	p.Log.Error("giving up on email", "message_id", s.message, "kind", kind, "attempts", t.Attempts, "terminal", t.Kind, "err", t.Cause.Error())
	metrics.Default.Inc("orchhub_ai_processing_failures_total", "kind", kind)
	f := fail(kind, t.Cause.Error(), t.Kind == "permanent")
	f.failed.Permanent = t.Kind == "permanent"
	return p.commit(ctx, env, s, runID, f)
}

// startRun creates the processing run (and emits EmailProcessingStarted) exactly once per
// (account, message, execution). running=false means the run already completed or failed.
func (p *Pipeline) startRun(ctx context.Context, env *eventsv1.Envelope, s scope) (id uuid.UUID, running bool, err error) {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, false, err
	}
	defer tx.Rollback(ctx)
	id = uuid.New()
	var got uuid.UUID
	err = tx.QueryRow(ctx, `INSERT INTO processing_runs(id,user_id,instance_id,execution_id,account_id,message_id,attempt_key,model)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (account_id,message_id,attempt_key) DO NOTHING RETURNING id`,
		id, s.user, s.instance, s.execution, s.account, s.message, s.key(), p.Agent.Name()).Scan(&got)
	switch {
	case err == nil:
		if err := outbox.EmitScoped(ctx, tx, consumerName, events.TopicAI, s.user, s.corr, s.sc(), &eventsv1.EmailProcessingStarted{
			RunId: id.String(), ExecutionId: s.execution, InstanceId: s.instance, AccountId: s.account, MessageId: s.message}); err != nil {
			return uuid.Nil, false, err
		}
		return id, true, tx.Commit(ctx)
	case errors.Is(err, pgx.ErrNoRows): // already exists
		var st string
		if err := tx.QueryRow(ctx, `SELECT id, status FROM processing_runs WHERE account_id=$1 AND message_id=$2 AND attempt_key=$3`,
			s.account, s.message, s.key()).Scan(&got, &st); err != nil {
			return uuid.Nil, false, err
		}
		return got, st == "running", nil // a crashed/retried attempt resumes; tools are idempotent
	}
	return uuid.Nil, false, err
}

func (p *Pipeline) markSeen(ctx context.Context, env *eventsv1.Envelope) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := outbox.Once(ctx, tx, inboxKey(ctx), env.EventId); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func fail(kind, reason string, permanent bool) *finish {
	return &finish{failed: &eventsv1.EmailProcessingFailed{Reason: truncate(reason, 500), Kind: kind, Permanent: permanent}}
}

// process fetches the message and runs the agent. It returns (nil, err) only for retryable failures.
func (p *Pipeline) process(ctx context.Context, s scope, runID uuid.UUID) (*finish, error) {
	if err := p.Agent.Ready(); err != nil {
		return fail("gate", err.Error(), true), nil
	}
	resp, err := p.Email.GetMessage(ctx, &emailv1.GetMessageRequest{UserId: s.user, AccountId: s.account, MessageId: s.message})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound: // deleted since listing
			return &finish{outcome: "irrelevant", model: p.Agent.Name()}, nil
		case codes.FailedPrecondition, codes.Unauthenticated, codes.PermissionDenied:
			return fail("provider", "mailbox authorization failed", true), nil
		}
		return nil, err // Unavailable / ResourceExhausted / unknown: retry
	}
	m := extract.FromProto(resp.GetMessage())
	if s.prefilter && !extract.LooksJobRelated(m) {
		return &finish{outcome: "irrelevant", model: p.Agent.Name()}, nil
	}
	thread := m.ThreadID
	if thread == "" {
		thread = s.thread
	}
	run := mcptools.NewRun(mcptools.RunContext{
		UserID: s.user, InstanceID: s.instance, AccountID: s.account, AccountEmail: s.accountEmail, ExecutionID: s.execution,
		RunID: runID.String(), MessageID: s.message, ThreadID: thread, Subject: m.Subject, ReceivedAt: m.InternalDate,
	}, m.From, m.Subject, m.Body, m.Snippet)
	res, err := p.Agent.Run(ctx, run, m)
	switch {
	case errors.Is(err, extract.ErrContentGate):
		return fail("gate", err.Error(), true), nil
	case errors.Is(err, agent.ErrPolicy):
		return fail("policy", err.Error(), true), nil
	case err != nil:
		return nil, err
	}
	return &finish{outcome: res.Outcome, appID: res.ApplicationID, reviewID: res.ReviewItemID, toolCalls: res.ToolCalls, model: res.Model,
		facts: res.Facts, confidence: res.Confidence, trace: res.Trace}, nil
}

// commit settles the run and emits exactly one lifecycle event in one transaction, guarded by the inbox and by the run's
// 'running' state (two workers racing on the same run cannot both settle it).
func (p *Pipeline) commit(ctx context.Context, env *eventsv1.Envelope, s scope, runID uuid.UUID, f *finish) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, inboxKey(ctx), env.EventId)
	if err != nil {
		return err
	}
	if !first {
		return nil
	}
	if f.failed != nil {
		metrics.Default.Inc("orchhub_ai_processing_failures_total", "kind", f.failed.Kind)
		tag, err := tx.Exec(ctx, `UPDATE processing_runs SET status='failed', error=$2, failure_kind=$3, failure_permanent=$4, finished_at=now() WHERE id=$1 AND status='running'`,
			runID, f.failed.Reason, f.failed.Kind, f.failed.Permanent)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return tx.Commit(ctx)
		}
		f.failed.RunId, f.failed.ExecutionId, f.failed.InstanceId, f.failed.AccountId, f.failed.MessageId = runID.String(), s.execution, s.instance, s.account, s.message
		err = outbox.EmitScoped(ctx, tx, consumerName, events.TopicAI, s.user, s.corr, s.sc(), f.failed)
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	var tt *agent.Totals
	var traceJSON []byte
	if f.trace != nil {
		tt, traceJSON = &f.trace.Totals, f.trace.JSON()
	} else {
		tt = &agent.Totals{}
	}
	tag, err := tx.Exec(ctx, `UPDATE processing_runs SET status='completed', outcome=$2, application_id=NULLIF($3,''), review_item_id=NULLIF($4,''),
		tool_calls=$5, model=$6, finished_at=now(),
		model_calls=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $8::int END, prompt_tokens=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $9::int END,
		completion_tokens=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $10::int END, reasoning_tokens=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $11::int END,
		total_tokens=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $12::int END, model_latency_ms=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $13::bigint END,
		tool_latency_ms=CASE WHEN $7::jsonb IS NULL THEN NULL ELSE $14::bigint END, trace=$7::jsonb
		WHERE id=$1 AND status='running'`, runID, f.outcome, f.appID, f.reviewID, f.toolCalls, f.model,
		traceJSON, tt.ModelCalls, tt.PromptTokens, tt.CompletionToks, tt.ReasoningToks, tt.TotalTokens, tt.ModelLatencyMS, tt.ToolLatencyMS)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return tx.Commit(ctx)
	}
	if len(f.facts) > 0 { // validated structured fields only; never email text
		raw, _ := json.Marshal(f.facts)
		conf := f.confidence
		if conf < 0 || conf > 1 {
			conf = 0
		}
		if _, err := tx.Exec(ctx, `INSERT INTO extraction_results(id,run_id,user_id,result,confidence,model) VALUES($1,$2,$3,$4,$5,$6)`,
			uuid.New(), runID, s.user, raw, conf, f.model); err != nil {
			return err
		}
	}
	err = outbox.EmitScoped(ctx, tx, consumerName, events.TopicAI, s.user, s.corr, s.sc(), &eventsv1.EmailProcessingCompleted{
		RunId: runID.String(), ExecutionId: s.execution, InstanceId: s.instance, AccountId: s.account, MessageId: s.message,
		Outcome: f.outcome, ApplicationId: f.appID, ReviewItemId: f.reviewID, ToolCalls: int32(f.toolCalls), Model: f.model})
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func truncate(s string, n int) string {
	if len(s) > n {
		return strings.ToValidUTF8(s[:n], "")
	}
	return s
}

var _ kafkax.Handler = (&Pipeline{}).Handle
var _ = time.Now
