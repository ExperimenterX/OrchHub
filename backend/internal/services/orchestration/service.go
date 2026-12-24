package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiv1 "orchhub/internal/gen/aiv1"
	commonv1 "orchhub/internal/gen/commonv1"
	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	pb "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/platform/corr"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/outbox"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrNeedsReauth = errors.New("account authorization expired; reauthorize first")
	ErrInvalid     = errors.New("invalid input")
	ErrConflict    = errors.New("a synchronisation is already active")
	ErrState       = errors.New("not allowed in the current state")
	ErrUnavailable = errors.New("this orchestrator is not available yet")
	ErrGateClosed  = errors.New("AI processing is not available")
)

// Instance states (onboarding state machine, see proto Instance).
const (
	stInitializing = "initializing"
	stAwaitingInt  = "awaiting_integration"
	stAwaitingCfg  = "awaiting_configuration"
	stReady        = "ready"
	stActive       = "active"
	stPaused       = "paused"
	stNeedsReauth  = "needs_reauth"
	stDisabled     = "disabled"
)

const activeExec = `('queued','running','paused')`

// Service holds the orchestration business logic. Email and AI are gRPC clients to the peer services.
type Service struct {
	Pool  *pgxpool.Pool
	Email emailv1.EmailIntegrationServiceClient
	AI    aiv1.AIServiceClient
	// Infra are the dependencies executions need in order to progress (broker, peer services, own outbox). While any is
	// down the stall watchdog is held (see Tick). TopicIDs (optional) detects broker data loss.
	Infra    []InfraCheck
	TopicIDs TopicIDs
}

// ---- config ----

type cfgJSON struct {
	SyncIntervalMinutes int `json:"sync_interval_minutes"`
	BatchSize           int `json:"batch_size"`
}

func (c cfgJSON) validate() error {
	if c.SyncIntervalMinutes < 1 || c.SyncIntervalMinutes > 1440 {
		return fmt.Errorf("%w: sync interval must be 1-1440 minutes", ErrInvalid)
	}
	if c.BatchSize < 1 || c.BatchSize > 100 {
		return fmt.Errorf("%w: batch_size must be 1-100", ErrInvalid)
	}
	return nil
}

func parseConfig(raw []byte) cfgJSON {
	c := cfgJSON{SyncIntervalMinutes: 15, BatchSize: 25}
	_ = json.Unmarshal(raw, &c)
	if c.SyncIntervalMinutes < 1 {
		c.SyncIntervalMinutes = 15
	}
	if c.BatchSize < 1 {
		c.BatchSize = 25
	}
	return c
}

// ---- history windows ----

// windowSince maps a history window to the backfill lower bound. "now" has no backfill (baseline run).
func windowSince(w string, now time.Time) (since time.Time, kind string, err error) {
	switch w {
	case "24h":
		return now.Add(-24 * time.Hour), "backfill", nil
	case "7d":
		return now.AddDate(0, 0, -7), "backfill", nil
	case "30d":
		return now.AddDate(0, 0, -30), "backfill", nil
	case "now":
		return time.Time{}, "baseline", nil
	}
	return time.Time{}, "", fmt.Errorf("%w: history window must be 24h, 7d, 30d or now", ErrInvalid)
}

// ---- helpers ----

func (s *Service) emit(ctx context.Context, tx pgx.Tx, userID uuid.UUID, correlation string, sc events.Scope, p proto.Message) error {
	if correlation == "" {
		correlation = corr.From(ctx)
	}
	return outbox.EmitScoped(ctx, tx, Name, events.TopicOrchestration, userID.String(), correlation, sc, p)
}

func (s *Service) emitInstance(ctx context.Context, tx pgx.Tx, userID, instID uuid.UUID, correlation string) error {
	var st string
	if err := tx.QueryRow(ctx, `SELECT status FROM orchestrator_instances WHERE id=$1`, instID).Scan(&st); err != nil {
		return err
	}
	return s.emit(ctx, tx, userID, correlation, events.Scope{InstanceID: instID.String()}, &eventsv1.InstanceChanged{InstanceId: instID.String(), Status: st})
}

func audit(ctx context.Context, tx pgx.Tx, userID uuid.UUID, actor, action, entity, entityID string) {
	tx.Exec(ctx, `INSERT INTO audit_log(user_id,actor,action,entity,entity_id) VALUES($1,$2,$3,$4,$5)`, userID, actor, action, entity, entityID)
}

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

// Gate asks the AI service whether mailbox content may be processed. reason != "" means "not ready".
// A transport failure is returned as err (callers decide whether to fail or retry).
func (s *Service) Gate(ctx context.Context) (reason string, err error) {
	r, err := s.AI.GetStatus(ctx, &aiv1.GetStatusRequest{})
	if err != nil {
		return "", err
	}
	if !r.Ready {
		if r.Reason == "" {
			return "AI service is not ready", nil
		}
		return r.Reason, nil
	}
	return "", nil
}

// requireGate turns a closed gate into ErrGateClosed (user-initiated actions fail fast instead of recording a
// failed run: nothing is read, and the user can retry once the AI service is configured).
func (s *Service) requireGate(ctx context.Context) error {
	reason, err := s.Gate(ctx)
	if err != nil {
		return err
	}
	if reason != "" {
		return fmt.Errorf("%w: %s", ErrGateClosed, reason)
	}
	return nil
}

// ---- templates ----

func (s *Service) ListTemplates(ctx context.Context) ([]*pb.Template, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id,name,description,availability,icon,required_integrations,required_permissions,sort_order
		FROM orchestrator_templates ORDER BY sort_order, name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*pb.Template
	for rows.Next() {
		var t pb.Template
		if err := rows.Scan(&t.Id, &t.Name, &t.Description, &t.Availability, &t.Icon, &t.RequiredIntegrations, &t.RequiredPermissions, &t.SortOrder); err != nil {
			return nil, err
		}
		out = append(out, &t)
	}
	return out, rows.Err()
}

// ---- queries ----

const instSelect = `SELECT i.id, i.template_id, t.name, i.status, i.account_id, i.account_email, i.account_status, i.history_window, i.health,
	i.last_error, i.last_success_at, i.config, i.onboarding_completed_at, i.created_at,
	COALESCE(s.enabled,false), COALESCE(s.interval_minutes,15), s.next_run_at, s.last_run_at
	FROM orchestrator_instances i JOIN orchestrator_templates t ON t.id=i.template_id LEFT JOIN schedules s ON s.instance_id=i.id`

func scanInst(r pgx.Row) (*pb.Instance, error) {
	var i pb.Instance
	var id uuid.UUID
	var accID *uuid.UUID
	var window, lastErr *string
	var lastOK, onboarded, nextRun, lastRun *time.Time
	var created time.Time
	var cfg []byte
	var sch pb.Schedule
	if err := r.Scan(&id, &i.TemplateId, &i.Name, &i.Status, &accID, &i.AccountEmail, &i.AccountStatus, &window, &i.Health,
		&lastErr, &lastOK, &cfg, &onboarded, &created, &sch.Enabled, &sch.IntervalMinutes, &nextRun, &lastRun); err != nil {
		return nil, err
	}
	i.Id = id.String()
	if accID != nil {
		i.AccountId = accID.String()
	}
	i.HistoryWindow, i.LastError, i.LastSuccessAt = str(window), str(lastErr), ts(lastOK)
	i.OnboardingComplete = onboarded != nil
	i.BatchSize = int32(parseConfig(cfg).BatchSize)
	i.CreatedAt = timestamppb.New(created)
	sch.NextRunAt, sch.LastRunAt = ts(nextRun), ts(lastRun)
	i.Schedule = &sch
	return &i, nil
}

func (s *Service) withLatest(ctx context.Context, i *pb.Instance) error {
	e, err := scanExec(s.Pool.QueryRow(ctx, `SELECT `+execCols+` FROM executions WHERE instance_id=$1 ORDER BY created_at DESC LIMIT 1`, i.Id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	i.LatestExecution = e
	return err
}

func (s *Service) ListInstances(ctx context.Context, userID uuid.UUID) ([]*pb.Instance, error) {
	rows, err := s.Pool.Query(ctx, instSelect+` WHERE i.user_id=$1 ORDER BY i.created_at`, userID)
	if err != nil {
		return nil, err
	}
	var out []*pb.Instance
	for rows.Next() {
		i, err := scanInst(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, i)
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}
	for _, i := range out {
		if err := s.withLatest(ctx, i); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *Service) GetInstance(ctx context.Context, userID, id uuid.UUID) (*pb.Instance, error) {
	i, err := scanInst(s.Pool.QueryRow(ctx, instSelect+` WHERE i.id=$1 AND i.user_id=$2`, id, userID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return i, s.withLatest(ctx, i)
}

const execCols = `id, instance_id, kind, status, discovered, enqueued, processed, relevant, apps_created, apps_updated, duplicates, failed, llm_failures, provider_errors, error, correlation_id, created_at, started_at, finished_at`

func scanExec(r pgx.Row) (*pb.Execution, error) {
	var j pb.Execution
	var id, inst uuid.UUID
	var c commonv1.SyncCounters
	var e *string
	var created time.Time
	var started, finished *time.Time
	if err := r.Scan(&id, &inst, &j.Kind, &j.Status, &c.Discovered, &c.Enqueued, &c.Processed, &c.Relevant, &c.AppsCreated, &c.AppsUpdated,
		&c.Duplicates, &c.Failed, &c.LlmFailures, &c.ProviderErrors, &e, &j.CorrelationId, &created, &started, &finished); err != nil {
		return nil, err
	}
	j.Id, j.InstanceId, j.Counters, j.Error = id.String(), inst.String(), &c, str(e)
	j.CreatedAt, j.StartedAt, j.FinishedAt = timestamppb.New(created), ts(started), ts(finished)
	return &j, nil
}

func (s *Service) ListExecutions(ctx context.Context, userID, instID uuid.UUID, limit int) ([]*pb.Execution, error) {
	if limit < 1 || limit > 50 {
		limit = 10
	}
	rows, err := s.Pool.Query(ctx, `SELECT `+execCols+` FROM executions WHERE instance_id=$1 AND user_id=$2 ORDER BY created_at DESC LIMIT $3`, instID, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*pb.Execution
	for rows.Next() {
		j, err := scanExec(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// ---- onboarding commands ----

// ActivateOrchestrator is the idempotent get-or-create of the user's instance of a template. It never starts a sync.
// Concurrent calls converge on the single row guaranteed by UNIQUE(user_id, template_id).
func (s *Service) ActivateOrchestrator(ctx context.Context, userID uuid.UUID, templateID string) (*pb.Instance, error) {
	var availability string
	err := s.Pool.QueryRow(ctx, `SELECT availability FROM orchestrator_templates WHERE id=$1`, templateID).Scan(&availability)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("%w: unknown orchestrator template", ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	if availability != "available" {
		return nil, ErrUnavailable
	}
	_, correlation := corr.Ensure(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	b, _ := json.Marshal(cfgJSON{SyncIntervalMinutes: 15, BatchSize: 25})
	var instID uuid.UUID
	var created bool
	err = tx.QueryRow(ctx, `INSERT INTO orchestrator_instances(id,user_id,template_id,status,config) VALUES($1,$2,$3,'initializing',$4)
		ON CONFLICT (user_id,template_id) DO UPDATE SET updated_at=orchestrator_instances.updated_at
		RETURNING id, (xmax = 0)`, uuid.New(), userID, templateID, b).Scan(&instID, &created)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO schedules(instance_id,user_id,enabled,interval_minutes) VALUES($1,$2,false,15) ON CONFLICT DO NOTHING`, instID, userID); err != nil {
		return nil, err
	}
	if created {
		audit(ctx, tx, userID, "user", "orchestrator.activate", "orchestrator", instID.String())
		if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
			return nil, err
		}
	} else {
		// A disabled instance is re-initialised (it must be configured and confirmed again).
		tag, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='initializing', account_id=NULL, account_email='', account_status='active',
			history_window=NULL, last_error=NULL, health='unknown', updated_at=now() WHERE id=$1 AND user_id=$2 AND status='disabled'`, instID, userID)
		if err != nil {
			return nil, err
		}
		if tag.RowsAffected() == 1 {
			audit(ctx, tx, userID, "user", "orchestrator.reactivate", "orchestrator", instID.String())
			if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
				return nil, err
			}
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	if err := s.resolveAccount(ctx, userID, instID, correlation); err != nil {
		slog.Warn("resolving integration account failed; instance stays initializing", "err", err, "instance", instID)
	}
	return s.GetInstance(ctx, userID, instID)
}

// resolveAccount moves an `initializing` / `awaiting_integration` instance forward by looking at the user's connected
// accounts: an active Gmail account -> awaiting_configuration (most recent one is selected), none -> awaiting_integration.
func (s *Service) resolveAccount(ctx context.Context, userID, instID uuid.UUID, correlation string) error {
	var cur string
	err := s.Pool.QueryRow(ctx, `SELECT status FROM orchestrator_instances WHERE id=$1 AND user_id=$2`, instID, userID).Scan(&cur)
	if err != nil {
		return err
	}
	if cur != stInitializing && cur != stAwaitingInt {
		return nil
	}
	resp, err := s.Email.ListAccounts(ctx, &emailv1.ListAccountsRequest{UserId: userID.String()})
	if err != nil {
		return err
	}
	var best *emailv1.Account
	for _, a := range resp.Accounts {
		if a.Provider != "gmail" || a.Status != "active" {
			continue
		}
		if best == nil || (a.CreatedAt != nil && (best.CreatedAt == nil || a.CreatedAt.AsTime().After(best.CreatedAt.AsTime()))) {
			best = a
		}
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var changed bool
	if best == nil {
		tag, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='awaiting_integration', updated_at=now() WHERE id=$1 AND user_id=$2 AND status='initializing'`, instID, userID)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected() == 1
	} else {
		accID, err := uuid.Parse(best.Id)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='awaiting_configuration', account_id=$3, account_email=$4, account_status='active', updated_at=now()
			WHERE id=$1 AND user_id=$2 AND status IN ('initializing','awaiting_integration')`, instID, userID, accID, best.Email)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected() == 1
	}
	if changed {
		if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// checkAccount validates a connected account for use by an instance (owned by the user, gmail, active).
func (s *Service) checkAccount(ctx context.Context, userID, accountID uuid.UUID) (*emailv1.Account, error) {
	acc, err := s.Email.GetAccount(ctx, &emailv1.GetAccountRequest{UserId: userID.String(), AccountId: accountID.String()})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, ErrNotFound // someone else's account looks like "not found"
		}
		return nil, err
	}
	if acc.Provider != "gmail" {
		return nil, ErrNotFound
	}
	if acc.Status != "active" {
		return nil, ErrNeedsReauth
	}
	return acc, nil
}

// ConfigureHistoricalImport stores the account and the history window and marks the instance `ready`. It never
// starts anything: the user's explicit confirmation is StartTracking.
func (s *Service) ConfigureHistoricalImport(ctx context.Context, userID, instID, accountID uuid.UUID, window string) (*pb.Instance, error) {
	if _, _, err := windowSince(window, time.Now()); err != nil {
		return nil, err
	}
	acc, err := s.checkAccount(ctx, userID, accountID)
	if err != nil {
		return nil, err
	}
	_, correlation := corr.Ensure(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var cur string
	err = tx.QueryRow(ctx, `SELECT status FROM orchestrator_instances WHERE id=$1 AND user_id=$2 FOR UPDATE`, instID, userID).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	switch cur {
	case stInitializing, stAwaitingInt, stAwaitingCfg, stReady:
	default:
		return nil, fmt.Errorf("%w: the import can only be configured before tracking starts (orchestrator is %s)", ErrState, cur)
	}
	if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='ready', account_id=$3, account_email=$4, account_status='active',
		history_window=$5, last_error=NULL, updated_at=now() WHERE id=$1 AND user_id=$2`, instID, userID, accountID, acc.Email, window); err != nil {
		return nil, err
	}
	audit(ctx, tx, userID, "user", "orchestrator.configure."+window, "orchestrator", instID.String())
	if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetInstance(ctx, userID, instID)
}

// StartTracking is the user's confirmation: it starts the first execution (backfill, or baseline for "now") and
// switches on background tracking. Idempotent: an already active execution is returned as is.
func (s *Service) StartTracking(ctx context.Context, userID, instID uuid.UUID) (*pb.Execution, error) {
	// An execution that is already active needs no gate check (idempotent replay).
	if e, err := s.activeExecution(ctx, userID, instID); err != nil {
		return nil, err
	} else if e != nil {
		return e, nil
	}
	if err := s.requireGate(ctx); err != nil {
		return nil, err
	}
	_, correlation := corr.Ensure(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var cur string
	var window *string
	var accID *uuid.UUID
	err = tx.QueryRow(ctx, `SELECT status, history_window, account_id FROM orchestrator_instances WHERE id=$1 AND user_id=$2 FOR UPDATE`, instID, userID).Scan(&cur, &window, &accID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if cur == stNeedsReauth {
		return nil, ErrNeedsReauth
	}
	if cur != stReady || window == nil || accID == nil {
		return nil, fmt.Errorf("%w: tracking can only be started once the import is configured (orchestrator is %s)", ErrState, cur)
	}
	since, kind, err := windowSince(*window, time.Now())
	if err != nil {
		return nil, err
	}
	var sincePtr *time.Time
	if kind == "backfill" {
		sincePtr = &since
	}
	id, err := s.startExecution(ctx, tx, userID, instID, kind, sincePtr, correlation)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='active', onboarding_completed_at=COALESCE(onboarding_completed_at, now()),
		last_error=NULL, updated_at=now() WHERE id=$1`, instID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE schedules SET enabled=true, next_run_at=now()+interval_minutes*interval '1 minute', updated_at=now() WHERE instance_id=$1`, instID); err != nil {
		return nil, err
	}
	audit(ctx, tx, userID, "user", "orchestrator.start."+kind, "orchestrator", instID.String())
	if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return scanExec(s.Pool.QueryRow(ctx, `SELECT `+execCols+` FROM executions WHERE id=$1`, id))
}

func (s *Service) activeExecution(ctx context.Context, userID, instID uuid.UUID) (*pb.Execution, error) {
	e, err := scanExec(s.Pool.QueryRow(ctx, `SELECT `+execCols+` FROM executions WHERE instance_id=$1 AND user_id=$2 AND status IN `+activeExec+` LIMIT 1`, instID, userID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return e, err
}

// startExecution inserts an executions row and emits SyncRequested atomically (the partial unique index guarantees
// at most one active execution per instance -> ErrConflict).
func (s *Service) startExecution(ctx context.Context, tx pgx.Tx, userID, instID uuid.UUID, kind string, since *time.Time, correlation string) (uuid.UUID, error) {
	id := uuid.New()
	if correlation == "" {
		correlation = uuid.NewString()
	}
	params := map[string]any{}
	if since != nil {
		params["since"] = since.UTC().Format(time.RFC3339)
	}
	pj, _ := json.Marshal(params)
	var ok bool
	err := tx.QueryRow(ctx, `INSERT INTO executions(id,user_id,instance_id,kind,status,params,correlation_id,last_progress_at)
		VALUES($1,$2,$3,$4,'queued',$5,$6,now()) ON CONFLICT DO NOTHING RETURNING true`, id, userID, instID, kind, pj, correlation).Scan(&ok)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, ErrConflict
	}
	if err != nil {
		return uuid.Nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET last_run_at=now() WHERE id=$1`, instID); err != nil {
		return uuid.Nil, err
	}
	if err := s.emitSyncRequested(ctx, tx, id); err != nil {
		return uuid.Nil, err
	}
	return id, s.emitState(ctx, tx, id)
}

// emitSyncRequested (re)publishes the run request; the integration service treats an existing run as a resume.
func (s *Service) emitSyncRequested(ctx context.Context, tx pgx.Tx, execID uuid.UUID) error {
	var userID, instID uuid.UUID
	var accID *uuid.UUID
	var email, kind, corrID string
	var params, cfg []byte
	err := tx.QueryRow(ctx, `SELECT e.user_id, e.instance_id, i.account_id, i.account_email, e.kind, e.correlation_id, e.params, i.config
		FROM executions e JOIN orchestrator_instances i ON i.id=e.instance_id WHERE e.id=$1`, execID).Scan(&userID, &instID, &accID, &email, &kind, &corrID, &params, &cfg)
	if err != nil {
		return err
	}
	if accID == nil {
		return fmt.Errorf("%w: no account selected", ErrState)
	}
	req := &eventsv1.SyncRequested{ExecutionId: execID.String(), InstanceId: instID.String(), AccountId: accID.String(), AccountEmail: email,
		Kind: kind, BatchSize: int32(parseConfig(cfg).BatchSize)}
	var p struct {
		Since string `json:"since"`
	}
	if json.Unmarshal(params, &p) == nil && p.Since != "" {
		if t, err := time.Parse(time.RFC3339, p.Since); err == nil {
			req.Since = timestamppb.New(t)
		}
	}
	return s.emit(ctx, tx, userID, corrID, events.Scope{InstanceID: instID.String(), ExecutionID: execID.String()}, req)
}

// emitState publishes the execution's current state (realtime clients + cursor commit by the integration service).
func (s *Service) emitState(ctx context.Context, tx pgx.Tx, execID uuid.UUID) error {
	var userID, instID uuid.UUID
	var st, kind, corrID string
	var c commonv1.SyncCounters
	err := tx.QueryRow(ctx, `SELECT user_id, instance_id, status, kind, correlation_id, discovered, enqueued, processed, relevant, apps_created, apps_updated,
		duplicates, failed, llm_failures, provider_errors FROM executions WHERE id=$1`, execID).Scan(&userID, &instID, &st, &kind, &corrID,
		&c.Discovered, &c.Enqueued, &c.Processed, &c.Relevant, &c.AppsCreated, &c.AppsUpdated, &c.Duplicates, &c.Failed, &c.LlmFailures, &c.ProviderErrors)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.emit(ctx, tx, userID, corrID, events.Scope{InstanceID: instID.String(), ExecutionID: execID.String()},
		&eventsv1.SyncStateChanged{ExecutionId: execID.String(), InstanceId: instID.String(), Status: st, Counters: &c, Kind: kind})
}

// TriggerSync starts a manual incremental execution (active instances only).
func (s *Service) TriggerSync(ctx context.Context, userID, instID uuid.UUID) (*pb.Execution, error) {
	if err := s.requireGate(ctx); err != nil {
		return nil, err
	}
	_, correlation := corr.Ensure(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var st string
	err = tx.QueryRow(ctx, `SELECT status FROM orchestrator_instances WHERE id=$1 AND user_id=$2 FOR UPDATE`, instID, userID).Scan(&st)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if st == stNeedsReauth {
		return nil, ErrNeedsReauth
	}
	if st != stActive {
		return nil, fmt.Errorf("%w: orchestrator is %s", ErrState, st)
	}
	id, err := s.startExecution(ctx, tx, userID, instID, "manual", nil, correlation)
	if err != nil {
		return nil, err
	}
	audit(ctx, tx, userID, "user", "orchestrator.sync.manual", "orchestrator", instID.String())
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return scanExec(s.Pool.QueryRow(ctx, `SELECT `+execCols+` FROM executions WHERE id=$1`, id))
}

// SetStatus handles pause / resume / disable.
func (s *Service) SetStatus(ctx context.Context, userID, instID uuid.UUID, action string) (*pb.Instance, error) {
	if action == "resume" {
		if err := s.requireGate(ctx); err != nil {
			return nil, err
		}
	}
	_, correlation := corr.Ensure(ctx)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var cur string
	err = tx.QueryRow(ctx, `SELECT status FROM orchestrator_instances WHERE id=$1 AND user_id=$2 FOR UPDATE`, instID, userID).Scan(&cur)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	switch action {
	case "pause":
		if cur != stActive {
			return nil, fmt.Errorf("%w: only an active orchestrator can be paused", ErrState)
		}
		if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='paused', updated_at=now() WHERE id=$1`, instID); err != nil {
			return nil, err
		}
		if err := s.controlExecutions(ctx, tx, userID, instID, "pause", "paused", correlation); err != nil {
			return nil, err
		}
	case "resume":
		if cur != stPaused {
			return nil, fmt.Errorf("%w: orchestrator is not paused", ErrState)
		}
		if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='active', updated_at=now() WHERE id=$1`, instID); err != nil {
			return nil, err
		}
		parked, err := s.resumeParked(ctx, tx, instID)
		if err != nil {
			return nil, err
		}
		if !parked {
			if _, err := s.startExecution(ctx, tx, userID, instID, "incremental", nil, correlation); err != nil && !errors.Is(err, ErrConflict) {
				return nil, err
			}
		}
	case "disable":
		if cur == stDisabled {
			return nil, fmt.Errorf("%w: orchestrator is already disabled", ErrState)
		}
		if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET status='disabled', updated_at=now() WHERE id=$1`, instID); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `UPDATE schedules SET enabled=false, updated_at=now() WHERE instance_id=$1`, instID); err != nil {
			return nil, err
		}
		if err := s.controlExecutions(ctx, tx, userID, instID, "cancel", "cancelled", correlation); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: unknown action", ErrInvalid)
	}
	audit(ctx, tx, userID, "user", "orchestrator."+action, "orchestrator", instID.String())
	if err := s.emitInstance(ctx, tx, userID, instID, correlation); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetInstance(ctx, userID, instID)
}

// controlExecutions moves the instance's active executions to newStatus and tells the integration service (pause | cancel).
func (s *Service) controlExecutions(ctx context.Context, tx pgx.Tx, userID, instID uuid.UUID, action, newStatus, correlation string) error {
	finish := ""
	if newStatus == "cancelled" {
		finish = ", finished_at=now()"
	}
	rows, err := tx.Query(ctx, `UPDATE executions SET status=$2`+finish+` WHERE instance_id=$1 AND status IN `+activeExec+` RETURNING id`, instID, newStatus)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		sc := events.Scope{InstanceID: instID.String(), ExecutionID: id.String()}
		if err := s.emit(ctx, tx, userID, correlation, sc, &eventsv1.SyncControlRequested{ExecutionId: id.String(), InstanceId: instID.String(), Action: action}); err != nil {
			return err
		}
		if err := s.emitState(ctx, tx, id); err != nil {
			return err
		}
	}
	return nil
}

// resumeParked continues the newest paused execution from its checkpoint (same execution id; integrations resumes).
func (s *Service) resumeParked(ctx context.Context, tx pgx.Tx, instID uuid.UUID) (bool, error) {
	var id uuid.UUID
	err := tx.QueryRow(ctx, `UPDATE executions SET status=CASE WHEN started_at IS NOT NULL THEN 'running' ELSE 'queued' END, last_progress_at=now()
		WHERE id=(SELECT id FROM executions WHERE instance_id=$1 AND status='paused' ORDER BY created_at DESC LIMIT 1) RETURNING id`, instID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := s.emitSyncRequested(ctx, tx, id); err != nil {
		return false, err
	}
	if err := s.maybeComplete(ctx, tx, id); err != nil { // everything may already have settled while paused
		return false, err
	}
	return true, s.emitState(ctx, tx, id)
}

// UpdateSchedule changes the incremental sync interval.
func (s *Service) UpdateSchedule(ctx context.Context, userID, instID uuid.UUID, minutes int) (*pb.Instance, error) {
	c := cfgJSON{SyncIntervalMinutes: minutes, BatchSize: 25}
	if err := c.validate(); err != nil {
		return nil, err
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET config=jsonb_set(config,'{sync_interval_minutes}',to_jsonb($3::int)), updated_at=now() WHERE id=$1 AND user_id=$2`, instID, userID, minutes)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrNotFound
	}
	if _, err := tx.Exec(ctx, `UPDATE schedules SET interval_minutes=$2::int, updated_at=now(),
		next_run_at=CASE WHEN enabled THEN COALESCE(last_run_at, now()) + $2::int*interval '1 minute' ELSE next_run_at END WHERE instance_id=$1 AND user_id=$3`, instID, minutes, userID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetInstance(ctx, userID, instID)
}

// ---- scheduler / watchdog ----

// ScheduleDue starts incremental executions for active instances whose schedule elapsed. Returns the number started.
// When the AI gate is closed or a peer is unreachable the tick is skipped silently (no failing runs are created).
func (s *Service) ScheduleDue(ctx context.Context) (int, error) {
	reason, err := s.Gate(ctx)
	if err != nil {
		slog.Warn("scheduler: AI service unreachable; skipping tick", "err", err)
		return 0, nil
	}
	if reason != "" {
		slog.Warn("scheduler: AI gate closed; skipping tick", "reason", reason)
		return 0, nil
	}
	rows, err := s.Pool.Query(ctx, `SELECT s.instance_id, s.user_id FROM schedules s JOIN orchestrator_instances i ON i.id=s.instance_id
		WHERE s.enabled AND s.next_run_at <= now() AND i.status='active' AND i.account_status='active' AND i.account_id IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM executions e WHERE e.instance_id=i.id AND e.status IN `+activeExec+`)
		ORDER BY s.next_run_at LIMIT 100`)
	if err != nil {
		return 0, err
	}
	type target struct{ inst, user uuid.UUID }
	var ts []target
	for rows.Next() {
		var x target
		if err := rows.Scan(&x.inst, &x.user); err != nil {
			rows.Close()
			return 0, err
		}
		ts = append(ts, x)
	}
	rows.Close()
	n := 0
	for _, x := range ts {
		started, err := s.scheduleOne(ctx, x.inst, x.user)
		if err != nil {
			return n, err
		}
		if started {
			n++
		}
	}
	return n, nil
}

func (s *Service) scheduleOne(ctx context.Context, instID, userID uuid.UUID) (bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	var iv int
	// SKIP LOCKED: replicas never schedule the same instance twice
	err = tx.QueryRow(ctx, `SELECT interval_minutes FROM schedules WHERE instance_id=$1 AND enabled AND next_run_at <= now() FOR UPDATE SKIP LOCKED`, instID).Scan(&iv)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := s.startExecution(ctx, tx, userID, instID, "incremental", nil, ""); err != nil {
		if errors.Is(err, ErrConflict) {
			return false, nil
		}
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE schedules SET last_run_at=now(), next_run_at=now()+$2*interval '1 minute', updated_at=now() WHERE instance_id=$1`, instID, iv); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// FailStalled fails executions that made no progress for `stall` so nothing hangs forever (and the one-active-execution
// rule cannot wedge an instance). The integration service is told to stop. Returns the number failed.
func (s *Service) FailStalled(ctx context.Context, stall time.Duration) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	msg := fmt.Sprintf("Execution stalled: no progress for %d minutes", int(stall.Minutes()))
	rows, err := tx.Query(ctx, `UPDATE executions SET status='failed', error=$2, finished_at=now() WHERE id IN (
		SELECT id FROM executions WHERE status IN ('queued','running') AND COALESCE(last_progress_at, started_at, created_at) < now() - $1::interval
		FOR UPDATE SKIP LOCKED) RETURNING id, user_id, instance_id`, fmt.Sprintf("%d seconds", int(stall.Seconds())), msg)
	if err != nil {
		return 0, err
	}
	type f struct{ id, user, inst uuid.UUID }
	var fs []f
	for rows.Next() {
		var x f
		if err := rows.Scan(&x.id, &x.user, &x.inst); err != nil {
			rows.Close()
			return 0, err
		}
		fs = append(fs, x)
	}
	rows.Close()
	for _, x := range fs {
		if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET health='degraded', last_error=$2, updated_at=now() WHERE id=$1`, x.inst, msg); err != nil {
			return 0, err
		}
		sc := events.Scope{InstanceID: x.inst.String(), ExecutionID: x.id.String()}
		if err := s.emit(ctx, tx, x.user, "", sc, &eventsv1.SyncControlRequested{ExecutionId: x.id.String(), InstanceId: x.inst.String(), Action: "cancel"}); err != nil {
			return 0, err
		}
		if err := s.emitState(ctx, tx, x.id); err != nil {
			return 0, err
		}
		if err := s.emitInstance(ctx, tx, x.user, x.inst, ""); err != nil {
			return 0, err
		}
	}
	return len(fs), tx.Commit(ctx)
}

// maybeComplete finishes the execution once listing is done and every discovered email settled. Completion is announced
// with SyncStateChanged{completed}: that event makes the integration service commit its pending provider cursor, so an
// interrupted execution is retried from the old cursor.
func (s *Service) maybeComplete(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	var instID, userID uuid.UUID
	var failed int
	err := tx.QueryRow(ctx, `UPDATE executions SET status='completed', finished_at=now(), last_progress_at=now()
		WHERE id=$1 AND status IN ('queued','running') AND listing_done AND processed+failed >= enqueued
		RETURNING instance_id, user_id, failed`, id).Scan(&instID, &userID, &failed)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	health := "healthy"
	if failed > 0 {
		health = "degraded"
	}
	if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET last_success_at=now(), health=$2,
		last_error=CASE WHEN $2='healthy' THEN NULL ELSE last_error END, updated_at=now() WHERE id=$1`, instID, health); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE schedules SET last_run_at=now(), next_run_at=now()+interval_minutes*interval '1 minute', updated_at=now() WHERE instance_id=$1`, instID); err != nil {
		return err
	}
	if err := s.emitState(ctx, tx, id); err != nil {
		return err
	}
	return s.emitInstance(ctx, tx, userID, instID, "")
}
