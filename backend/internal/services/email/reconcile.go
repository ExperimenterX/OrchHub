package email

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/metrics"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
)

// reconcileBatch bounds how many messages one reconcile command re-emits (the orchestrator repeats the command, and the
// round-robin order guarantees every reference is reached).
const reconcileBatch = 500

// reconcileExecution re-drives one execution from PostgreSQL state after events were lost (broker outage / data loss).
// It only re-announces facts this service owns: the listing progress snapshot (cumulative, so idempotent for the
// orchestrator) and EmailDiscovered for the execution's references that are not known to be settled (all=false) or for
// every reference of the execution (all=true, last resort). The AI Service answers an already settled message with its
// recorded outcome and the orchestrator settles each message once, so nothing is double counted or re-processed.
func (s *Service) reconcileExecution(ctx context.Context, tx pg.DBTX, userID uuid.UUID, executionID string, all bool) error {
	eid, err := uuid.Parse(executionID)
	if err != nil {
		return kafkax.Permanent(fmt.Errorf("SyncControlRequested: bad execution_id"))
	}
	var accountID, instanceID uuid.UUID
	var kind, status, corrID string
	var discovered, duplicates, enqueued, perr int
	var listingDone bool
	var runErr, newHist *string
	err = tx.QueryRow(ctx, `SELECT account_id, instance_id, kind, status, correlation_id, discovered, duplicates, enqueued, provider_errors, listing_done, error, pending_history_id
		FROM sync_runs WHERE execution_id=$1 AND user_id=$2`, eid, userID).
		Scan(&accountID, &instanceID, &kind, &status, &corrID, &discovered, &duplicates, &enqueued, &perr, &listingDone, &runErr, &newHist)
	if err == pgx.ErrNoRows {
		return nil // never seen here (the orchestrator re-publishes SyncRequested for that case)
	}
	if err != nil {
		return err
	}
	sc := events.Scope{InstanceID: instanceID.String(), ExecutionID: eid.String()}
	metrics.Default.Inc("orchhub_reconcile_commands_total", "service", producerName, "mode", map[bool]string{false: "pending", true: "all"}[all])
	switch status {
	case "failed":
		reason := "sync failed"
		if runErr != nil {
			reason = *runErr
		}
		return outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, userID.String(), corrID, sc,
			&eventsv1.SyncFailed{ExecutionId: eid.String(), InstanceId: instanceID.String(), Reason: reason})
	case "completed":
	default:
		return nil // still listing / paused / cancelled: the sync worker (or the user) owns what happens next
	}
	prog := &eventsv1.SyncListingProgress{ExecutionId: eid.String(), InstanceId: instanceID.String(), Discovered: int32(discovered),
		Duplicates: int32(duplicates), Enqueued: int32(enqueued), ListingDone: listingDone, ProviderErrors: int32(perr)}
	if newHist != nil {
		prog.NewHistoryId = *newHist
	}
	if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, userID.String(), corrID, sc, prog); err != nil {
		return err
	}
	var accountEmail string
	if err := tx.QueryRow(ctx, `SELECT email FROM connected_accounts WHERE id=$1`, accountID).Scan(&accountEmail); err != nil && err != pgx.ErrNoRows {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT id, provider_message_id, thread_id, COALESCE(internal_date, created_at) FROM email_references
		WHERE user_id=$1 AND last_execution_id=$2 AND (status='pending' OR ($3::boolean AND status IN ('processed','irrelevant','failed')))
		ORDER BY COALESCE(reconcile_at, '-infinity'::timestamptz), list_seq LIMIT $4 FOR UPDATE`, userID, eid, all, reconcileBatch)
	if err != nil {
		return err
	}
	type ref struct {
		id      uuid.UUID
		msg, th string
		at      time.Time
	}
	var refs []ref
	for rows.Next() {
		var x ref
		if err := rows.Scan(&x.id, &x.msg, &x.th, &x.at); err != nil {
			rows.Close()
			return err
		}
		refs = append(refs, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	sort.SliceStable(refs, func(i, j int) bool { return refs[i].at.Before(refs[j].at) }) // oldest first, like the original emission
	prefilter := kind == "incremental" || kind == "manual"
	for _, x := range refs {
		if _, err := tx.Exec(ctx, `UPDATE email_references SET reconcile_at=now() WHERE id=$1`, x.id); err != nil {
			return err
		}
		if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, userID.String(), corrID, sc, &eventsv1.EmailDiscovered{
			ExecutionId: eid.String(), InstanceId: instanceID.String(), AccountId: accountID.String(), AccountEmail: accountEmail,
			MessageId: x.msg, ThreadId: x.th, Prefilter: prefilter}); err != nil {
			return err
		}
	}
	metrics.Default.Add("orchhub_reconcile_reemitted_total", float64(len(refs)), "service", producerName)
	return nil
}

// SettleTerminal is the kafkax OnTerminal hook. If the integration service can never act on a SyncRequested it tells the
// orchestrator, so the execution fails visibly instead of waiting for the stall watchdog.
func (s *Service) SettleTerminal(ctx context.Context, env *eventsv1.Envelope, t kafkax.Terminal) error {
	e, ok := events.Payload(env).(*eventsv1.SyncRequested)
	if !ok {
		return nil
	}
	userID, err := uuid.Parse(env.UserId)
	if err != nil {
		return nil
	}
	if _, err := uuid.Parse(e.ExecutionId); err != nil {
		return nil
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	reason := "the integration service could not start this sync"
	if t.Cause != nil {
		reason += ": " + t.Cause.Error()
	}
	if len(reason) > 300 {
		reason = reason[:300]
	}
	if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, userID.String(), env.CorrelationId,
		events.Scope{InstanceID: e.InstanceId, ExecutionID: e.ExecutionId}, &eventsv1.SyncFailed{ExecutionId: e.ExecutionId, InstanceId: e.InstanceId, Reason: reason}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
