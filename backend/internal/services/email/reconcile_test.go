package email

import (
	"testing"

	"github.com/google/uuid"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/kafkax"
)

// newFixtureOtherUser is the same service seen by a different user.
func newFixtureOtherUser(f *fixture) *fixture {
	o := *f
	o.user = uuid.New()
	return &o
}

func TestFailedReferenceHoldsTheGmailCursorUntilPermanent(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	if len(disc) < 2 {
		t.Fatalf("need messages, got %d", len(disc))
	}
	// the AI Service gave up on one message (transient failure) and settled the rest
	f.deliver(&eventsv1.EmailProcessingFailed{AccountId: f.acc.id.String(), MessageId: disc[0].MessageId, ExecutionId: id.String(), Kind: "llm", Reason: "model down"})
	f.executionState(id, "completed")
	if _, ok := f.checkpoint(); ok {
		t.Fatal("the cursor advanced past an unsettled (failed, retryable) message")
	}
	// a later run re-lists it from the old cursor and re-emits it (the reference is retried, not skipped)
	f.request("backfill", 50, nil) // no checkpoint exists, so the next run re-lists from the start (same window as the first)
	f.runOnce()
	if got := outboxOf[*eventsv1.EmailDiscovered](f); len(got) <= len(disc) {
		t.Fatalf("failed message was not re-emitted by the next run (%d -> %d)", len(disc), len(got))
	}
	// permanently failed references never hold the cursor
	f.deliver(&eventsv1.EmailProcessingFailed{AccountId: f.acc.id.String(), MessageId: disc[0].MessageId, Kind: "policy", Permanent: true, Reason: "bad"})
	if f.count(`SELECT count(*) FROM email_references WHERE status='failed' AND permanent`) != 1 {
		t.Fatal("permanent flag not recorded")
	}
	if _, err := f.pool.Exec(f.ctx, `UPDATE email_references SET status='processed' WHERE status='pending'`); err != nil {
		t.Fatal(err)
	}
}

func TestRepeatedlyFailingReferenceBecomesPermanent(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	m := disc[0].MessageId
	if _, err := f.pool.Exec(f.ctx, `UPDATE email_references SET reemit_count=$2 WHERE provider_message_id=$1`, m, maxReferenceRetries); err != nil {
		t.Fatal(err)
	}
	f.deliver(&eventsv1.EmailProcessingFailed{AccountId: f.acc.id.String(), MessageId: m, ExecutionId: id.String(), Kind: "llm", Reason: "model down"})
	if f.count(`SELECT count(*) FROM email_references WHERE provider_message_id=$1 AND permanent`, m) != 1 {
		t.Fatal("a reference that exhausted its retries must stop holding the cursor")
	}
}

func TestPendingReferencesAreGivenTimeToSettleThenRetried(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	f.runOnce()
	// completed arrives before the email service consumed the last AI events: transient error -> durable retry
	err := f.s.HandleEvent(f.ctx, envelope(f.t, f.user, &eventsv1.SyncStateChanged{ExecutionId: id.String(), InstanceId: f.inst.String(), Status: "completed"}))
	if err == nil || kafkax.IsPermanent(err) {
		t.Fatalf("want a retryable error while references are pending, got %v", err)
	}
	if f.count(`SELECT count(*) FROM inbox WHERE consumer='email'`) != 0 {
		t.Fatal("a failed attempt must not be recorded in the inbox")
	}
	if _, ok := f.checkpoint(); ok {
		t.Fatal("cursor advanced")
	}
}

// After events were lost the orchestrator asks for a reconcile: only the unsettled references are re-emitted under the same
// execution, oldest first, and the listing snapshot is re-announced. Settled references are not re-sent (unless reconcile_all).
func TestReconcileReemitsOnlyUnsettledReferences(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	n := len(disc)
	if n < 3 {
		t.Fatalf("need >=3 messages, got %d", n)
	}
	// two messages were settled before the broker lost its data
	for _, d := range disc[:2] {
		f.deliver(&eventsv1.EmailProcessingCompleted{AccountId: f.acc.id.String(), MessageId: d.MessageId, ExecutionId: id.String(), Outcome: "no_change"})
	}
	if _, err := f.pool.Exec(f.ctx, `DELETE FROM outbox`); err != nil { // everything published-but-lost
		t.Fatal(err)
	}
	f.deliver(&eventsv1.SyncControlRequested{ExecutionId: id.String(), InstanceId: f.inst.String(), Action: "reconcile"})
	re := outboxOf[*eventsv1.EmailDiscovered](f)
	if len(re) != n-2 {
		t.Fatalf("re-emitted %d, want only the %d unsettled", len(re), n-2)
	}
	for _, d := range re {
		if d.ExecutionId != id.String() || d.AccountId != f.acc.id.String() {
			t.Fatalf("re-emission lost its execution scope: %+v", d)
		}
	}
	prog := outboxOf[*eventsv1.SyncListingProgress](f)
	if len(prog) != 1 || !prog[0].ListingDone || int(prog[0].Enqueued) != n {
		t.Fatalf("progress snapshot not re-announced: %+v", prog)
	}
	// escalation re-sends everything of the execution
	f.pool.Exec(f.ctx, `DELETE FROM outbox`)
	f.deliver(&eventsv1.SyncControlRequested{ExecutionId: id.String(), InstanceId: f.inst.String(), Action: "reconcile_all"})
	if got := len(outboxOf[*eventsv1.EmailDiscovered](f)); got != n {
		t.Fatalf("reconcile_all re-emitted %d of %d", got, n)
	}
	// a foreign user's command does nothing
	f.pool.Exec(f.ctx, `DELETE FROM outbox`)
	other := newFixtureOtherUser(f)
	other.deliver(&eventsv1.SyncControlRequested{ExecutionId: id.String(), Action: "reconcile_all"})
	if got := len(outboxOf[*eventsv1.EmailDiscovered](f)); got != 0 {
		t.Fatalf("another user's reconcile re-emitted %d messages", got)
	}
}

func TestUnstartableSyncRequestIsReportedAsFailed(t *testing.T) {
	f := newFixture(t, "fake")
	exec, inst := uuid.NewString(), uuid.NewString()
	env := envelope(t, f.user, &eventsv1.SyncRequested{ExecutionId: exec, InstanceId: inst, AccountId: "not-a-uuid", Kind: "backfill"})
	if err := f.s.SettleTerminal(f.ctx, env, kafkax.Terminal{Kind: "permanent", Cause: errPlain("malformed ids")}); err != nil {
		t.Fatal(err)
	}
	got := outboxOf[*eventsv1.SyncFailed](f)
	if len(got) != 1 || got[0].ExecutionId != exec {
		t.Fatalf("%+v", got)
	}
}

type errPlain string

func (e errPlain) Error() string { return string(e) }
