package outbox_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/messaging/mtest"
	"orchhub/internal/platform/outbox"
)

type fakePub struct {
	mu      sync.Mutex
	fail    func(m kafkax.Msg) error
	hook    func()
	sent    []kafkax.Msg
	batches int
}

func (f *fakePub) PublishBatch(_ context.Context, msgs []kafkax.Msg) []error {
	if f.hook != nil {
		f.hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches++
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		if f.fail != nil {
			if err := f.fail(m); err != nil {
				errs[i] = err
				continue
			}
		}
		f.sent = append(f.sent, m)
	}
	return errs
}

func (f *fakePub) keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.sent {
		out = append(out, m.Key)
	}
	return out
}

func newRelay(t *testing.T, pool *pgxpool.Pool, pub kafkax.Publisher) *outbox.Relay {
	return &outbox.Relay{Pool: pool, Producer: pub, Batch: 3, Lease: 30 * time.Second, Timeout: time.Second,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func add(t *testing.T, pool *pgxpool.Pool, user string, n int) []string {
	t.Helper()
	var ids []string
	for i := 0; i < n; i++ {
		env, _ := events.New("test", user, "c", &eventsv1.UserDataDeletionRequested{})
		if err := outbox.Add(context.Background(), pool, "orchhub.test.v1", env); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, env.EventId)
	}
	return ids
}

func count(t *testing.T, pool *pgxpool.Pool, q string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// No database transaction (and no row lock) is held while the broker is being talked to.
func TestNoTransactionHeldAcrossPublish(t *testing.T) {
	pool := mtest.Pool(t)
	add(t, pool, "u1", 3)
	pub := &fakePub{}
	pub.hook = func() {
		var idle int
		pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle in transaction'
			AND query ILIKE '%outbox%' AND pid<>pg_backend_pid()`).Scan(&idle)
		if idle > 0 {
			t.Errorf("%d idle-in-transaction relay sessions during publish", idle)
		}
		tx, err := pool.Begin(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		defer tx.Rollback(context.Background())
		// NOWAIT fails if the relay still holds row locks on these rows
		rows, err := tx.Query(context.Background(), `SELECT id FROM outbox WHERE published_at IS NULL FOR UPDATE NOWAIT`)
		if err != nil {
			t.Errorf("relay holds row locks during publish: %v", err)
			return
		}
		rows.Close()
	}
	r := newRelay(t, pool, pub)
	if n, err := r.FlushOnce(context.Background()); err != nil || n != 3 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL AND locked_by IS NULL`) != 3 {
		t.Fatal("rows not acknowledged")
	}
}

// A relay that crashes after claiming leaves its lease behind; once it expires the rows are published exactly once more.
func TestLeaseRecoveryAfterCrash(t *testing.T) {
	pool := mtest.Pool(t)
	add(t, pool, "u1", 3)
	crashed := newRelay(t, pool, &fakePub{})
	rows, err := crashed.Claim(context.Background()) // claim, then "crash" before publishing
	if err != nil || len(rows) != 3 {
		t.Fatalf("claim %d %v", len(rows), err)
	}
	pub := &fakePub{}
	other := newRelay(t, pool, pub)
	if n, _ := other.FlushOnce(context.Background()); n != 0 {
		t.Fatalf("rows under a live lease must not be claimed by another relay (got %d)", n)
	}
	pool.Exec(context.Background(), `UPDATE outbox SET lease_expires_at = now() - interval '1 second'`)
	if n, err := other.FlushOnce(context.Background()); err != nil || n != 3 {
		t.Fatalf("after lease expiry: n=%d err=%v", n, err)
	}
	if got := count(t, pool, `SELECT max(attempts) FROM outbox`); got != 2 {
		t.Fatalf("attempts=%d (claimed twice)", got)
	}
}

// A broker outage leaves everything in the outbox (leases released, error recorded); recovery publishes it in order.
func TestOutageThenRecovery(t *testing.T) {
	pool := mtest.Pool(t)
	ids := add(t, pool, "u1", 4)
	down := errors.New("broker unavailable")
	pub := &fakePub{fail: func(kafkax.Msg) error { return down }}
	r := newRelay(t, pool, pub)
	for i := 0; i < 3; i++ {
		if _, err := r.FlushOnce(context.Background()); err == nil {
			t.Fatal("want publish error during outage")
		}
	}
	r.Stats(context.Background())
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL AND locked_by IS NULL AND lease_expires_at IS NULL`); n != 4 {
		t.Fatalf("outage left %d unpublished rows with released leases, want 4", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE last_error LIKE '%unavailable%' AND attempts>=3`); n != 3 {
		t.Fatalf("failed attempts were not recorded (%d)", n)
	}
	pub.fail = nil
	total := 0
	for {
		n, err := r.FlushOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		total += n
		if n == 0 {
			break
		}
	}
	if total != 4 || count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`) != 0 {
		t.Fatalf("recovered %d of 4", total)
	}
	// event identity is preserved (payload carries the original event ids, in order)
	var got []string
	for _, m := range pub.sent {
		var env eventsv1.Envelope
		if err := protoUnmarshal(m.Value, &env); err != nil {
			t.Fatal(err)
		}
		got = append(got, env.EventId)
	}
	for i := range ids {
		if got[i] != ids[i] {
			t.Fatalf("order/identity broken: %v vs %v", got, ids)
		}
	}
}

// A record that can never be published is set aside and does not block later events of the same user.
func TestPoisonRowDoesNotBlockTheKey(t *testing.T) {
	pool := mtest.Pool(t)
	add(t, pool, "u1", 3)
	first := true
	pub := &fakePub{fail: func(kafkax.Msg) error {
		if first {
			first = false
			return kerr.MessageTooLarge
		}
		return nil
	}}
	r := newRelay(t, pool, pub)
	if _, err := r.FlushOnce(context.Background()); err == nil {
		t.Fatal("want error for the poison row")
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE dead_at IS NOT NULL`); n != 1 {
		t.Fatalf("dead rows=%d", n)
	}
	if n, err := r.FlushOnce(context.Background()); err != nil || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`); n != 2 {
		t.Fatalf("published=%d want 2", n)
	}
}

// Per-user order across several claim batches and two interleaved users.
func TestPerKeyOrderAcrossBatches(t *testing.T) {
	pool := mtest.Pool(t)
	var want []string
	for i := 0; i < 4; i++ {
		want = append(want, add(t, pool, "u1", 1)...)
		add(t, pool, "u2", 1)
	}
	pub := &fakePub{}
	r := newRelay(t, pool, pub)
	for {
		n, err := r.FlushOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	var got []string
	for _, m := range pub.sent {
		if m.Key == "u1" {
			var env eventsv1.Envelope
			protoUnmarshal(m.Value, &env)
			got = append(got, env.EventId)
		}
	}
	if len(got) != 4 {
		t.Fatalf("u1 events=%d", len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("u1 order broken")
		}
	}
}

// An earlier unpublished row that is leased by another relay holds back later rows of the same user.
func TestLaterRowsWaitForALeasedEarlierRow(t *testing.T) {
	pool := mtest.Pool(t)
	add(t, pool, "u1", 2)
	pool.Exec(context.Background(), `UPDATE outbox SET locked_by='other', lease_expires_at=now()+interval '1 minute' WHERE id=(SELECT min(id) FROM outbox)`)
	r := newRelay(t, pool, &fakePub{})
	if n, _ := r.FlushOnce(context.Background()); n != 0 {
		t.Fatalf("claimed %d rows ahead of a leased earlier row of the same key", n)
	}
}

// The DLQ topic copy is published asynchronously and survives broker outages.
func TestDeadLetterTopicPublishRetried(t *testing.T) {
	pool := mtest.Pool(t)
	store := messaging.NewStore(pool)
	_, err := store.Park(context.Background(), kafkax.DeadLetter{Consumer: "ai", Topic: "orchhub.integrations.v1", Partition: 2, Offset: 7,
		EventID: uuid.NewString(), UserID: "u1", Type: "EmailDiscovered", Kind: "exhausted", Error: "boom", Attempts: 6, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	pub := &fakePub{fail: func(kafkax.Msg) error { return errors.New("down") }}
	r := newRelay(t, pool, pub)
	if _, err := r.PublishDeadLetters(context.Background()); err == nil {
		t.Fatal("want error")
	}
	if count(t, pool, `SELECT count(*) FROM dead_letters WHERE published_at IS NULL`) != 1 {
		t.Fatal("dead letter must stay unpublished during the outage")
	}
	pub.fail = nil
	if n, err := r.PublishDeadLetters(context.Background()); err != nil || n != 1 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	m := pub.sent[0]
	if m.Topic != events.TopicDLQ || m.Headers["dlq-group"] != "ai" || m.Headers["dlq-source"] != "orchhub.integrations.v1/2/7" {
		t.Fatalf("%+v", m)
	}
}

// Housekeeping must never remove anything still needed for delivery, de-duplication or recovery.
func TestHousekeepingNeverUndermineDedupOrRecovery(t *testing.T) {
	pool := mtest.Pool(t)
	ctx := context.Background()
	store := messaging.NewStore(pool)
	// outbox: unpublished (old) must stay, published (old) goes, published (recent) stays
	add(t, pool, "u1", 3)
	pool.Exec(ctx, `UPDATE outbox SET created_at = now() - interval '30 days'`)
	pool.Exec(ctx, `UPDATE outbox SET published_at = now() - interval '5 days' WHERE id = (SELECT min(id) FROM outbox)`)
	pool.Exec(ctx, `UPDATE outbox SET published_at = now() - interval '1 hour' WHERE id = (SELECT max(id) FROM outbox)`)
	// inbox: 2d (kept), 7.5d (kept: Kafka retains 7d, so redelivery is still possible), 12d (pruned)
	for _, h := range []int{48, 180, 288} {
		pool.Exec(ctx, `INSERT INTO inbox(consumer,event_id,received_at) VALUES('c',$1, now() - make_interval(hours => $2))`, uuid.New(), h)
	}
	// retries: active (kept), 30 days idle (pruned)
	pool.Exec(ctx, `INSERT INTO consumer_retries(consumer,event_id,attempts,last_attempt_at) VALUES('c',$1,2,now())`, uuid.New())
	pool.Exec(ctx, `INSERT INTO consumer_retries(consumer,event_id,attempts,last_attempt_at) VALUES('c',$1,2,now()-interval '30 days')`, uuid.New())
	// dead letters: new+old (kept forever), replayed (kept), discarded old (pruned), discarded recent (kept)
	mk := func(off int64, status string, age string) {
		id, err := store.Park(ctx, kafkax.DeadLetter{Consumer: "c", Topic: "t", Offset: off, Kind: "permanent", Payload: []byte("p")})
		if err != nil {
			t.Fatal(err)
		}
		pool.Exec(ctx, `UPDATE dead_letters SET status=$2, published_at=now(), updated_at=now()-$3::interval WHERE id=$1`, id, status, age)
	}
	mk(1, "new", "400 days")
	mk(2, "replayed", "400 days")
	mk(3, "discarded", "400 days")
	mk(4, "discarded", "1 day")

	r := newRelay(t, pool, &fakePub{})
	r.Retain = outbox.Retention{Inbox: time.Hour, KafkaRetention: 7 * 24 * time.Hour} // misconfigured inbox window is clamped up
	r.Housekeep(ctx)

	check := func(name, q string, want int) {
		t.Helper()
		if got := count(t, pool, q); got != want {
			t.Errorf("%s: got %d want %d", name, got, want)
		}
	}
	check("unpublished outbox kept", `SELECT count(*) FROM outbox WHERE published_at IS NULL`, 1)
	check("old published outbox pruned", `SELECT count(*) FROM outbox WHERE published_at < now() - interval '2 days'`, 0)
	check("recent published outbox kept", `SELECT count(*) FROM outbox WHERE published_at IS NOT NULL`, 1)
	check("inbox within topic retention kept", `SELECT count(*) FROM inbox WHERE received_at > now() - interval '9 days'`, 2)
	check("inbox past retention+margin pruned", `SELECT count(*) FROM inbox WHERE received_at < now() - interval '9 days'`, 0)
	check("active retry kept", `SELECT count(*) FROM consumer_retries WHERE last_attempt_at > now() - interval '1 day'`, 1)
	check("idle retry pruned", `SELECT count(*) FROM consumer_retries`, 1)
	check("dead letters (new, replayed, recent discard) kept", `SELECT count(*) FROM dead_letters`, 3)
	check("old discarded pruned", `SELECT count(*) FROM dead_letters WHERE status='discarded' AND updated_at < now() - interval '90 days'`, 0)
}
