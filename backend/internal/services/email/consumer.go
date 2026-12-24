package email

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/metrics"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
)

// referenceStatus maps an EmailProcessingCompleted outcome to the email_references status.
var referenceStatus = map[string]string{
	"irrelevant": "irrelevant", "no_change": "processed", "created": "processed", "updated": "processed", "review": "processed",
}

// HandleEvent applies one consumed event. Every event is applied at most once (inbox) and atomically with
// its inbox record. Events this service does not care about are acknowledged without work.
func (s *Service) HandleEvent(ctx context.Context, env *eventsv1.Envelope) error {
	p := events.Payload(env)
	switch e := p.(type) {
	case *eventsv1.SyncRequested, *eventsv1.SyncControlRequested, *eventsv1.EmailProcessingCompleted,
		*eventsv1.EmailProcessingFailed, *eventsv1.UserDataDeletionRequested:
	case *eventsv1.SyncStateChanged:
		if e.Status != "completed" { // progress snapshots are not ours to handle (and would flood the inbox)
			return nil
		}
	default:
		return nil
	}
	userID, err := uuid.Parse(env.UserId)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("%s: bad user_id", env.Type))
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, consumerName, env.EventId)
	if err != nil {
		return err
	}
	if !first {
		return nil
	}
	switch e := p.(type) {
	case *eventsv1.SyncRequested:
		err = createRun(ctx, tx, userID, e, env.CorrelationId)
	case *eventsv1.SyncControlRequested:
		err = s.control(ctx, tx, userID, e)
	case *eventsv1.SyncStateChanged:
		err = promoteCheckpoint(ctx, tx, userID, e.ExecutionId)
	case *eventsv1.EmailProcessingCompleted:
		st := referenceStatus[e.Outcome]
		if st == "" {
			return kafkax.Permanent(fmt.Errorf("EmailProcessingCompleted: unknown outcome %q", e.Outcome))
		}
		err = setReference(ctx, tx, userID, e.AccountId, e.MessageId, st, "", false)
	case *eventsv1.EmailProcessingFailed:
		reason := e.Reason
		if len(reason) > 500 {
			reason = reason[:500]
		}
		if reason == "" {
			reason = "processing failed"
		}
		err = setReference(ctx, tx, userID, e.AccountId, e.MessageId, "failed", reason, e.Permanent)
	case *eventsv1.UserDataDeletionRequested:
		// accounts cascade to credentials, checkpoints and references; runs/grants are keyed by user
		if _, err = tx.Exec(ctx, `DELETE FROM sync_runs WHERE user_id=$1`, userID); err == nil {
			if _, err = tx.Exec(ctx, `DELETE FROM oauth_grants WHERE user_id=$1`, userID); err == nil {
				_, err = tx.Exec(ctx, `DELETE FROM connected_accounts WHERE user_id=$1`, userID)
			}
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// maxReferenceRetries: a reference that keeps failing for non-permanent reasons is retried (by later listings, from the
// old Gmail cursor) this many times, then counts as permanently failed so it can no longer hold the cursor back.
const maxReferenceRetries = 5

func setReference(ctx context.Context, tx pg.DBTX, userID uuid.UUID, accountID, messageID, st, reason string, permanent bool) error {
	aid, err := uuid.Parse(accountID)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("bad account_id %q", accountID))
	}
	_, err = tx.Exec(ctx, `UPDATE email_references SET status=$4, processed_at=now(), updated_at=now(), error=NULLIF($5,''),
		permanent = ($4='failed' AND ($6 OR reemit_count >= $7))
		WHERE account_id=$1 AND provider_message_id=$2 AND user_id=$3`, aid, messageID, userID, st, reason, permanent, maxReferenceRetries)
	return err
}

// control pauses or cancels a run; a running worker notices at its next checkpoint (its page
// transaction only commits while the run is still 'running').
func (s *Service) control(ctx context.Context, tx pg.DBTX, userID uuid.UUID, e *eventsv1.SyncControlRequested) error {
	var st string
	switch e.Action {
	case "pause":
		st = "paused"
	case "cancel":
		st = "cancelled"
	case "reconcile", "reconcile_all":
		return s.reconcileExecution(ctx, tx, userID, e.ExecutionId, e.Action == "reconcile_all")
	default:
		return kafkax.Permanent(fmt.Errorf("SyncControlRequested: unknown action %q", e.Action))
	}
	_, err := tx.Exec(ctx, `UPDATE sync_runs SET status=$3, updated_at=now() WHERE execution_id=$1 AND user_id=$2 AND status IN ('queued','running','paused')`, e.ExecutionId, userID, st)
	return err
}

// promoteCheckpoint makes the pending provider cursor of a COMPLETED execution the durable checkpoint for
// (account, instance). Failed / cancelled executions never reach here, so their cursor is never committed and the
// next incremental run re-lists from the old one (references de-duplicate). The cursor never moves backwards.
func promoteCheckpoint(ctx context.Context, tx pg.DBTX, userID uuid.UUID, executionID string) error {
	eid, err := uuid.Parse(executionID)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("SyncStateChanged: bad execution_id"))
	}
	var accountID, instanceID uuid.UUID
	var pending *string
	err = tx.QueryRow(ctx, `SELECT account_id, instance_id, pending_history_id FROM sync_runs
		WHERE execution_id=$1 AND user_id=$2 AND status='completed'`, eid, userID).Scan(&accountID, &instanceID, &pending)
	if err == pgx.ErrNoRows || (err == nil && pending == nil) {
		return nil // not our run, or it did not finish listing: nothing to commit
	}
	if err != nil {
		return err
	}
	// The Gmail cursor must never move past unsettled work. A reference of this execution that failed for a non-permanent
	// reason keeps the old cursor (the next incremental run re-lists it); one that is still pending is given a moment to
	// settle (durable retry), because its EmailProcessing* event may simply not have been consumed here yet.
	var failedOpen, pendingOpen int
	if err := tx.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='failed' AND NOT permanent), count(*) FILTER (WHERE status='pending')
		FROM email_references WHERE user_id=$1 AND last_execution_id=$2`, userID, eid).Scan(&failedOpen, &pendingOpen); err != nil {
		return err
	}
	if failedOpen > 0 {
		metrics.Default.Inc("orchhub_checkpoint_held_total", "reason", "failed_references")
		slog.Warn("gmail cursor not advanced: failed references remain", "execution", eid, "failed", failedOpen)
		return nil
	}
	if pendingOpen > 0 {
		return fmt.Errorf("checkpoint: %d references of execution %s are still settling", pendingOpen, eid)
	}
	var cur *string
	if err := tx.QueryRow(ctx, `SELECT history_id FROM sync_checkpoints WHERE account_id=$1 AND instance_id=$2 AND user_id=$3`, accountID, instanceID, userID).Scan(&cur); err != nil && err != pgx.ErrNoRows {
		return err
	}
	if cur != nil && !historyAdvances(*cur, *pending) {
		_, err = tx.Exec(ctx, `UPDATE sync_checkpoints SET last_synced_at=now(), updated_at=now() WHERE account_id=$1 AND instance_id=$2 AND user_id=$3`, accountID, instanceID, userID)
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO sync_checkpoints(id,user_id,account_id,instance_id,history_id) VALUES($1,$2,$3,$4,$5)
		ON CONFLICT (account_id, instance_id) DO UPDATE SET history_id=EXCLUDED.history_id, last_synced_at=now(), updated_at=now()`,
		uuid.New(), userID, accountID, instanceID, *pending)
	return err
}

// historyAdvances reports whether `next` is a later Gmail history id than `cur` (ids are numeric strings).
func historyAdvances(cur, next string) bool {
	c, e1 := strconv.ParseUint(cur, 10, 64)
	n, e2 := strconv.ParseUint(next, 10, 64)
	if e1 != nil || e2 != nil {
		return true // opaque ids: trust the provider's latest
	}
	return n >= c
}
