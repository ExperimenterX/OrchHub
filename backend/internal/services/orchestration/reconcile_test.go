package orchestration

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func (e *env) silence(execID string, d string) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), `UPDATE executions SET last_progress_at = now() - $2::interval, last_reconcile_at=NULL WHERE id=$1`, execID, d); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func TestReconcileRedrivesOnlySilentUnsettledExecutions(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 3, true, "h1")) // listing done, 3 enqueued, none settled
	e.pool.Exec(ctx, `DELETE FROM outbox`)
	if n, err := e.svc.Reconcile(ctx, 2*time.Minute); err != nil || n != 0 {
		t.Fatalf("a fresh execution must not be re-driven: %d %v", n, err)
	}
	e.silence(x.Id, "10 minutes")
	if n, err := e.svc.Reconcile(ctx, 2*time.Minute); err != nil || n != 1 {
		t.Fatalf("silent execution: %d %v", n, err)
	}
	var got *eventsv1.SyncControlRequested
	for _, ev := range e.outbox() {
		if c, ok := events.Payload(ev).(*eventsv1.SyncControlRequested); ok {
			got = c
		}
	}
	if got == nil || got.Action != "reconcile" || got.ExecutionId != x.Id {
		t.Fatalf("command: %+v", got)
	}
	// rate limited: not again within the grace window
	if n, _ := e.svc.Reconcile(ctx, 2*time.Minute); n != 0 {
		t.Fatal("re-driven twice inside the grace window")
	}
	// escalates to reconcile_all after repeated attempts, and is bounded
	for k := 0; k < MaxReconciles+2; k++ {
		e.pool.Exec(ctx, `UPDATE executions SET last_reconcile_at=NULL WHERE id=$1`, x.Id)
		e.svc.Reconcile(ctx, 2*time.Minute)
	}
	if e.count(`SELECT reconcile_count FROM executions WHERE id=$1`, x.Id) != MaxReconciles {
		t.Fatal("re-drives are not bounded")
	}
	if e.count(`SELECT count(*) FROM outbox WHERE payload IS NOT NULL`) < 3 {
		t.Fatal("no escalation commands")
	}
	// fully settled executions are never re-driven
	e.pool.Exec(ctx, `UPDATE executions SET reconcile_count=0, last_reconcile_at=NULL, processed=3 WHERE id=$1`, x.Id)
	if n, _ := e.svc.Reconcile(ctx, 2*time.Minute); n != 0 {
		t.Fatal("settled execution re-driven")
	}
}

func TestReconcileRepublishesSyncRequestedForNeverStartedExecution(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	_, x := e.started("24h") // queued, the integration service never reported anything
	e.pool.Exec(ctx, `DELETE FROM outbox`)
	e.silence(x.Id, "10 minutes")
	if n, err := e.svc.Reconcile(ctx, 2*time.Minute); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if e.outboxTypes()["SyncRequested"] != 1 {
		t.Fatalf("SyncRequested not re-published: %v", e.outboxTypes())
	}
}

// A broker/peer outage must not fail executions: the stall clock is held while infrastructure is down.
func TestInfrastructureOutageHoldsTheStallClock(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	_, x := e.started("24h")
	e.pool.Exec(ctx, `UPDATE executions SET status='running' WHERE id=$1`, x.Id)
	e.silence(x.Id, "2 hours")
	down := true
	e.svc.Infra = []InfraCheck{{Name: "kafka", Check: func(context.Context) error {
		if down {
			return errors.New("broker unavailable")
		}
		return nil
	}}}
	e.svc.Tick(ctx, quiet(), 30*time.Minute, 2*time.Minute)
	if got := e.exec(x.Id); got.Status != "running" {
		t.Fatalf("execution failed during an outage: %s", got.Status)
	}
	if e.count(`SELECT count(*) FROM executions WHERE id=$1 AND last_progress_at > now() - interval '1 minute'`, x.Id) != 1 {
		t.Fatal("stall clock not held")
	}
	// outage over, but the execution really is stalled afterwards: the watchdog still works
	down = false
	e.silence(x.Id, "2 hours")
	e.pool.Exec(ctx, `UPDATE executions SET reconcile_count=$2 WHERE id=$1`, x.Id, MaxReconciles)
	e.svc.Tick(ctx, quiet(), 30*time.Minute, 2*time.Minute)
	if got := e.exec(x.Id); got.Status != "failed" {
		t.Fatalf("genuinely stalled execution not failed: %s", got.Status)
	}
}

// Kafka topics recreated (volume lost): unsettled executions are re-driven at once, from PostgreSQL.
func TestTopicResetTriggersImmediateReconcile(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 2, true, "h"))
	ids := map[string]string{"orchhub.ai.v1": "aaaa"}
	e.svc.TopicIDs = func(context.Context) (map[string]string, error) { return ids, nil }
	if err := e.svc.DetectTopicReset(ctx, quiet()); err != nil { // first look only records the ids
		t.Fatal(err)
	}
	e.pool.Exec(ctx, `DELETE FROM outbox`)
	if err := e.svc.DetectTopicReset(ctx, quiet()); err != nil || e.outboxTypes()["SyncControlRequested"] != 0 {
		t.Fatalf("unchanged topics must not trigger anything: %v %v", err, e.outboxTypes())
	}
	ids["orchhub.ai.v1"] = "bbbb" // recreated
	if err := e.svc.DetectTopicReset(ctx, quiet()); err != nil {
		t.Fatal(err)
	}
	if e.outboxTypes()["SyncControlRequested"] != 1 || e.count(`SELECT reconcile_count FROM executions WHERE id=$1`, x.Id) != 1 {
		t.Fatalf("no immediate reconcile after topic reset: %v", e.outboxTypes())
	}
}

// The settlement ledger is the de-duplication record for EmailProcessing* events: keep it while an event could still be
// re-delivered (execution running, or finished less than the retention window ago).
func TestHousekeepKeepsSettlementLedgerWhileRedeliveryIsPossible(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 1, true, "h"))
	e.deliver(completed(x.Id, i.AccountId, "m1", "created")) // completes the execution
	if e.exec(x.Id).Status != "completed" {
		t.Fatal("setup")
	}
	e.svc.Housekeep(ctx, 10*24*time.Hour)
	if e.count(`SELECT count(*) FROM execution_messages`) != 1 {
		t.Fatal("ledger pruned while redelivery is still possible")
	}
	e.pool.Exec(ctx, `UPDATE executions SET finished_at = now() - interval '11 days' WHERE id=$1`, x.Id)
	e.svc.Housekeep(ctx, 10*24*time.Hour)
	if e.count(`SELECT count(*) FROM execution_messages`) != 0 {
		t.Fatal("ledger of a long finished execution not pruned")
	}
	// a running execution's ledger is never pruned, however old
	e.pool.Exec(ctx, `INSERT INTO execution_messages(execution_id,message_id,outcome) VALUES($1,'m9','created') ON CONFLICT DO NOTHING`, x.Id)
	e.pool.Exec(ctx, `UPDATE executions SET status='running', finished_at=NULL, created_at = now() - interval '60 days' WHERE id=$1`, x.Id)
	e.svc.Housekeep(ctx, 10*24*time.Hour)
	if e.count(`SELECT count(*) FROM execution_messages WHERE execution_id=$1`, x.Id) != 1 {
		t.Fatal("ledger of an unfinished execution pruned")
	}
}
