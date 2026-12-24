package orchestration

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/outbox"
)

// Topics this service subscribes to: integrations (listing progress, failures, account status), ai (processing
// lifecycle) and gateway (user-data deletion). ApplicationChanged is informational and not consumed.
var ConsumedTopics = []string{events.TopicEmail, events.TopicAI, events.TopicGateway}

// HandleEvent applies one event idempotently: the inbox row and all effects (state changes + outbox emits)
// commit in one transaction, so redelivery is a no-op.
func (s *Service) HandleEvent(ctx context.Context, env *eventsv1.Envelope) error {
	p := events.Payload(env)
	switch p.(type) {
	case *eventsv1.SyncListingProgress, *eventsv1.SyncFailed, *eventsv1.AccountStatusChanged, *eventsv1.AccountDisconnected,
		*eventsv1.EmailProcessingCompleted, *eventsv1.EmailProcessingFailed, *eventsv1.UserDataDeletionRequested:
	default:
		return nil // not ours
	}
	userID, err := uuid.Parse(env.UserId)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("bad user_id %q", env.UserId))
	}
	var gateOpen bool
	if m, ok := p.(*eventsv1.AccountStatusChanged); ok && m.Status == "active" {
		// only needed to restart syncs after reauthorisation; resolve before opening the transaction
		if reason, gerr := s.Gate(ctx); gerr == nil && reason == "" {
			gateOpen = true
		}
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, consumer, env.EventId)
	if err != nil {
		return err
	}
	if !first {
		return nil
	}
	switch m := p.(type) {
	case *eventsv1.SyncListingProgress:
		err = s.onListingProgress(ctx, tx, userID, m)
	case *eventsv1.EmailProcessingCompleted:
		err = s.onProcessingCompleted(ctx, tx, userID, m)
	case *eventsv1.EmailProcessingFailed:
		err = s.onProcessingFailed(ctx, tx, userID, m)
	case *eventsv1.SyncFailed:
		err = s.onSyncFailed(ctx, tx, userID, m)
	case *eventsv1.AccountStatusChanged:
		err = s.onAccountStatus(ctx, tx, userID, env.CorrelationId, gateOpen, m)
	case *eventsv1.AccountDisconnected:
		err = s.onAccountDisconnected(ctx, tx, userID, env.CorrelationId, m)
	case *eventsv1.UserDataDeletionRequested:
		err = s.onUserDeleted(ctx, tx, userID)
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func parseID(s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, kafkax.Permanent(fmt.Errorf("bad id %q", s))
	}
	return id, nil
}

// finish runs after any counter change: completion check + throttled progress event.
func (s *Service) finish(ctx context.Context, tx pgx.Tx, execID uuid.UUID, progress bool) error {
	if err := s.maybeComplete(ctx, tx, execID); err != nil {
		return err
	}
	if progress {
		return s.emitState(ctx, tx, execID)
	}
	return nil
}

func (s *Service) onListingProgress(ctx context.Context, tx pgx.Tx, userID uuid.UUID, m *eventsv1.SyncListingProgress) error {
	id, err := parseID(m.ExecutionId)
	if err != nil {
		return err
	}
	// Cumulative snapshot: GREATEST makes it order- and duplicate-safe.
	var instID uuid.UUID
	err = tx.QueryRow(ctx, `UPDATE executions SET discovered=GREATEST(discovered,$3), duplicates=GREATEST(duplicates,$4), enqueued=GREATEST(enqueued,$5),
		provider_errors=GREATEST(provider_errors,$6), listing_done=(listing_done OR $7), pending_history_id=COALESCE(NULLIF($8,''), pending_history_id),
		status=CASE WHEN status='queued' THEN 'running' ELSE status END, started_at=COALESCE(started_at, now()), last_progress_at=now()
		WHERE id=$1 AND user_id=$2 AND status IN `+activeExec+` RETURNING instance_id`,
		id, userID, m.Discovered, m.Duplicates, m.Enqueued, m.ProviderErrors, m.ListingDone, m.NewHistoryId).Scan(&instID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil // cancelled / finished / unknown / foreign execution
	}
	if err != nil {
		return err
	}
	return s.finish(ctx, tx, id, true)
}

// settle records (execution, message) once; false means it was already counted.
func settle(ctx context.Context, tx pgx.Tx, execID uuid.UUID, msgID, outcome string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO execution_messages(execution_id,message_id,outcome) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, execID, msgID, outcome)
	return tag.RowsAffected() == 1, err
}

// onProcessingCompleted settles one message of an execution from the AI Service's lifecycle event.
func (s *Service) onProcessingCompleted(ctx context.Context, tx pgx.Tx, userID uuid.UUID, m *eventsv1.EmailProcessingCompleted) error {
	id, err := parseID(m.ExecutionId)
	if err != nil {
		return err
	}
	if !s.owns(ctx, tx, userID, id) {
		return nil
	}
	ok, err := settle(ctx, tx, id, m.MessageId, m.Outcome)
	if err != nil || !ok {
		return err
	}
	var processed, failed, relevant, created, updated int
	switch m.Outcome {
	case "irrelevant":
		processed = 1
	case "created":
		processed, relevant, created = 1, 1, 1
	case "updated":
		processed, relevant, updated = 1, 1, 1
	case "no_change", "review":
		processed, relevant = 1, 1
	default: // unknown outcome: do not lose the message, count it as failed
		failed = 1
	}
	return s.bump(ctx, tx, userID, id, processed, failed, relevant, created, updated, 0, 0)
}

func (s *Service) onProcessingFailed(ctx context.Context, tx pgx.Tx, userID uuid.UUID, m *eventsv1.EmailProcessingFailed) error {
	id, err := parseID(m.ExecutionId)
	if err != nil {
		return err
	}
	if !s.owns(ctx, tx, userID, id) {
		return nil
	}
	ok, err := settle(ctx, tx, id, m.MessageId, "failed:"+m.Kind)
	if err != nil || !ok {
		return err
	}
	var llm, prov int
	switch m.Kind {
	case "llm":
		llm = 1
	case "provider":
		prov = 1
	}
	return s.bump(ctx, tx, userID, id, 0, 1, 0, 0, 0, llm, prov)
}

// owns reports whether the execution is active and belongs to the event's user. Events for foreign, unknown,
// finished or cancelled executions are ignored (and leave no settlement row behind).
func (s *Service) owns(ctx context.Context, tx pgx.Tx, userID, execID uuid.UUID) bool {
	var n int
	return tx.QueryRow(ctx, `SELECT 1 FROM executions WHERE id=$1 AND user_id=$2 AND status IN `+activeExec, execID, userID).Scan(&n) == nil
}

func (s *Service) bump(ctx context.Context, tx pgx.Tx, userID, id uuid.UUID, processed, failed, relevant, created, updated, llm, prov int) error {
	var total int
	err := tx.QueryRow(ctx, `UPDATE executions SET processed=processed+$3, failed=failed+$4, relevant=relevant+$5, apps_created=apps_created+$6,
		apps_updated=apps_updated+$7, llm_failures=llm_failures+$8, provider_errors=provider_errors+$9, last_progress_at=now()
		WHERE id=$1 AND user_id=$2 AND status IN `+activeExec+` RETURNING processed+failed`, id, userID, processed, failed, relevant, created, updated, llm, prov).Scan(&total)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.finish(ctx, tx, id, total%10 == 0)
}

func (s *Service) onSyncFailed(ctx context.Context, tx pgx.Tx, userID uuid.UUID, m *eventsv1.SyncFailed) error {
	id, err := parseID(m.ExecutionId)
	if err != nil {
		return err
	}
	var instID uuid.UUID
	err = tx.QueryRow(ctx, `UPDATE executions SET status='failed', error=$3, finished_at=now(), last_progress_at=now()
		WHERE id=$1 AND user_id=$2 AND status IN `+activeExec+` RETURNING instance_id`, id, userID, m.Reason).Scan(&instID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if m.ReauthRequired {
		_, err = tx.Exec(ctx, `UPDATE orchestrator_instances SET status='needs_reauth', health='failing', last_error=$2, account_status='expired', updated_at=now()
			WHERE account_id=(SELECT account_id FROM orchestrator_instances WHERE id=$1) AND user_id=$3 AND status IN ('active','paused')`, instID, m.Reason, userID)
	} else {
		_, err = tx.Exec(ctx, `UPDATE orchestrator_instances SET health='failing', last_error=$2, updated_at=now() WHERE id=$1`, instID, m.Reason)
	}
	if err != nil {
		return err
	}
	if err := s.emitState(ctx, tx, id); err != nil {
		return err
	}
	return s.emitInstance(ctx, tx, userID, instID, "")
}

type instRef struct {
	id, user uuid.UUID
}

func collect(rows pgx.Rows) ([]instRef, error) {
	defer rows.Close()
	var out []instRef
	for rows.Next() {
		var x instRef
		if err := rows.Scan(&x.id, &x.user); err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, rows.Err()
}

// cancelActive cancels the active executions of the given instances.
func (s *Service) cancelActive(ctx context.Context, tx pgx.Tx, insts []instRef, correlation string) error {
	for _, x := range insts {
		if err := s.controlExecutions(ctx, tx, x.user, x.id, "cancel", "cancelled", correlation); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) onAccountStatus(ctx context.Context, tx pgx.Tx, userID uuid.UUID, correlation string, gateOpen bool, m *eventsv1.AccountStatusChanged) error {
	acc, err := parseID(m.AccountId)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE orchestrator_instances SET account_status=$3, account_email=COALESCE(NULLIF($4,''), account_email), updated_at=now()
		WHERE account_id=$1 AND user_id=$2`, acc, userID, m.Status, m.AccountEmail); err != nil {
		return err
	}
	var affected []instRef
	switch m.Status {
	case "expired", "revoked":
		rows, err := tx.Query(ctx, `UPDATE orchestrator_instances SET status='needs_reauth', health='failing',
			last_error='Gmail authorization expired or was revoked. Please reauthorize.', updated_at=now()
			WHERE account_id=$1 AND user_id=$2 AND status IN ('active','paused') RETURNING id, user_id`, acc, userID)
		if err != nil {
			return err
		}
		if affected, err = collect(rows); err != nil {
			return err
		}
		if err := s.cancelActive(ctx, tx, affected, correlation); err != nil {
			return err
		}
		// not tracking yet: the chosen account is unusable, go back to asking for an integration
		rows, err = tx.Query(ctx, `UPDATE orchestrator_instances SET status='awaiting_integration', account_id=NULL, account_email='', updated_at=now()
			WHERE account_id=$1 AND user_id=$2 AND status IN ('awaiting_configuration','ready') RETURNING id, user_id`, acc, userID)
		if err != nil {
			return err
		}
		more, err := collect(rows)
		if err != nil {
			return err
		}
		affected = append(affected, more...)
	case "active":
		// (1) a new/reauthorised account: onboarding instances waiting for an integration advance
		rows, err := tx.Query(ctx, `UPDATE orchestrator_instances SET status='awaiting_configuration', account_id=$1, account_email=$3, account_status='active', updated_at=now()
			WHERE user_id=$2 AND status IN ('initializing','awaiting_integration') RETURNING id, user_id`, acc, userID, m.AccountEmail)
		if err != nil {
			return err
		}
		if affected, err = collect(rows); err != nil {
			return err
		}
		// (2) reauthorised: reactivate parked instances; an incremental execution resumes tracking
		rows, err = tx.Query(ctx, `UPDATE orchestrator_instances SET status='active', last_error=NULL, health='unknown', updated_at=now()
			WHERE account_id=$1 AND user_id=$2 AND status='needs_reauth' RETURNING id, user_id`, acc, userID)
		if err != nil {
			return err
		}
		reactivated, err := collect(rows)
		if err != nil {
			return err
		}
		for _, x := range reactivated {
			if _, err := tx.Exec(ctx, `UPDATE schedules SET enabled=true, next_run_at=now(), updated_at=now() WHERE instance_id=$1`, x.id); err != nil {
				return err
			}
			if gateOpen {
				if _, err := s.startExecution(ctx, tx, x.user, x.id, "incremental", nil, correlation); err != nil && !errors.Is(err, ErrConflict) {
					return err
				}
			}
		}
		affected = append(affected, reactivated...)
	case "disconnected":
		return s.disableAccount(ctx, tx, acc, userID, correlation)
	default:
		rows, err := tx.Query(ctx, `SELECT id, user_id FROM orchestrator_instances WHERE account_id=$1 AND user_id=$2`, acc, userID)
		if err != nil {
			return err
		}
		if affected, err = collect(rows); err != nil {
			return err
		}
	}
	for _, x := range affected {
		if err := s.emitInstance(ctx, tx, x.user, x.id, correlation); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) onAccountDisconnected(ctx context.Context, tx pgx.Tx, userID uuid.UUID, correlation string, m *eventsv1.AccountDisconnected) error {
	acc, err := parseID(m.AccountId)
	if err != nil {
		return err
	}
	if err := s.disableAccount(ctx, tx, acc, userID, correlation); err != nil {
		return err
	}
	audit(ctx, tx, userID, "system", "account.disconnect", "account", acc.String())
	return nil
}

// disableAccount reacts to a disconnected account: tracking instances are disabled (executions cancelled), instances
// still being onboarded fall back to awaiting_integration.
func (s *Service) disableAccount(ctx context.Context, tx pgx.Tx, acc, userID uuid.UUID, correlation string) error {
	rows, err := tx.Query(ctx, `UPDATE orchestrator_instances SET status='disabled', account_status='disconnected', updated_at=now()
		WHERE account_id=$1 AND user_id=$2 AND status IN ('active','paused','needs_reauth') RETURNING id, user_id`, acc, userID)
	if err != nil {
		return err
	}
	disabled, err := collect(rows)
	if err != nil {
		return err
	}
	for _, x := range disabled {
		if _, err := tx.Exec(ctx, `UPDATE schedules SET enabled=false, updated_at=now() WHERE instance_id=$1`, x.id); err != nil {
			return err
		}
	}
	if err := s.cancelActive(ctx, tx, disabled, correlation); err != nil {
		return err
	}
	rows, err = tx.Query(ctx, `UPDATE orchestrator_instances SET status='awaiting_integration', account_id=NULL, account_email='', account_status='active', updated_at=now()
		WHERE account_id=$1 AND user_id=$2 AND status IN ('awaiting_configuration','ready') RETURNING id, user_id`, acc, userID)
	if err != nil {
		return err
	}
	reset, err := collect(rows)
	if err != nil {
		return err
	}
	for _, x := range append(disabled, reset...) {
		if err := s.emitInstance(ctx, tx, x.user, x.id, correlation); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) onUserDeleted(ctx context.Context, tx pgx.Tx, userID uuid.UUID) error {
	for _, q := range []string{
		`DELETE FROM execution_messages WHERE execution_id IN (SELECT id FROM executions WHERE user_id=$1)`,
		`DELETE FROM executions WHERE user_id=$1`,
		`DELETE FROM schedules WHERE user_id=$1`,
		`DELETE FROM orchestrator_instances WHERE user_id=$1`,
		`DELETE FROM audit_log WHERE user_id=$1`,
	} {
		if _, err := tx.Exec(ctx, q, userID); err != nil {
			return err
		}
	}
	return nil
}
