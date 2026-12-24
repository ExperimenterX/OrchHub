package kafkax_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/messaging/mtest"
)

var fast = kafkax.Policy{MaxAttempts: 3, BaseBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond}

func envelope(t *testing.T) (*eventsv1.Envelope, []byte) {
	t.Helper()
	env, err := events.New("test", uuid.NewString(), "corr", &eventsv1.UserDataDeletionRequested{})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := proto.Marshal(env)
	return env, b
}

func rec(b []byte) *kgo.Record {
	return &kgo.Record{Topic: "orchhub.test.v1", Partition: 1, Offset: 42, Value: b}
}

func newConsumer(store kafkax.Store, h kafkax.Handler) *kafkax.Consumer {
	return &kafkax.Consumer{Group: "g", Handler: h, Store: store, Policy: fast, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

// flakyStore fails Park a number of times, like a database outage while an event must be dead-lettered.
type flakyStore struct {
	kafkax.Store
	mu        sync.Mutex
	parkFails int
	parkCalls int
}

func (f *flakyStore) Park(ctx context.Context, d kafkax.DeadLetter) (int64, error) {
	f.mu.Lock()
	f.parkCalls++
	fail := f.parkFails > 0
	if fail {
		f.parkFails--
	}
	f.mu.Unlock()
	if fail {
		return 0, errors.New("database unavailable")
	}
	return f.Store.Park(ctx, d)
}

func count(t *testing.T, store *messaging.PGStore, q string, args ...any) int {
	t.Helper()
	var n int
	if err := store.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// The DLQ-publication bug: a record whose dead letter cannot be persisted must NOT be committed (the partition blocks
// and retries until it is durably parked).
func TestParkFailureBlocksInsteadOfAdvancing(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	fs := &flakyStore{Store: store, parkFails: 3}
	var calls atomic.Int32
	c := newConsumer(fs, func(context.Context, *eventsv1.Envelope) error { calls.Add(1); return kafkax.Permanent(errors.New("bad")) })
	_, b := envelope(t)
	if ok := kafkax.ProcessForTest(c, context.Background(), rec(b)); !ok {
		t.Fatal("record should be committable once parked")
	}
	if fs.parkCalls != 4 || calls.Load() != 1 {
		t.Fatalf("park calls=%d handler calls=%d (want 4 and 1)", fs.parkCalls, calls.Load())
	}
	if n := count(t, store, `SELECT count(*) FROM dead_letters`); n != 1 {
		t.Fatalf("dead letters=%d", n)
	}
}

func TestParkFailureThenShutdownLeavesOffsetUncommitted(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	fs := &flakyStore{Store: store, parkFails: 1 << 30} // DB never comes back
	c := newConsumer(fs, func(context.Context, *eventsv1.Envelope) error { return kafkax.Permanent(errors.New("bad")) })
	_, b := envelope(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if ok := kafkax.ProcessForTest(c, ctx, rec(b)); ok {
		t.Fatal("an unparked record must never be reported as committable")
	}
	if n := count(t, store, `SELECT count(*) FROM dead_letters`); n != 0 {
		t.Fatalf("dead letters=%d", n)
	}
}

// Retry counters are durable: a restart (new Consumer, same database) continues the count instead of starting over.
func TestRetryCountSurvivesRestart(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	env, b := envelope(t)
	var calls atomic.Int32
	ctxA, cancelA := context.WithCancel(context.Background())
	a := newConsumer(store, func(context.Context, *eventsv1.Envelope) error {
		if calls.Add(1) == 2 {
			cancelA() // the process dies right after the second failure
		}
		return errors.New("llm unavailable")
	})
	a.Policy.BaseBackoff = 50 * time.Millisecond
	a.Policy.MaxBackoff = 50 * time.Millisecond
	if ok := kafkax.ProcessForTest(a, ctxA, rec(b)); ok {
		t.Fatal("interrupted record must not be committable")
	}
	st, _ := store.RetryState(context.Background(), "g", env.EventId)
	if st.Attempts < 1 {
		t.Fatalf("attempts after crash=%d", st.Attempts)
	}
	var terminal atomic.Int32
	b2 := newConsumer(store, func(context.Context, *eventsv1.Envelope) error { calls.Add(1); return errors.New("llm unavailable") })
	b2.OnTerminal = func(_ context.Context, e *eventsv1.Envelope, tm kafkax.Terminal) error {
		terminal.Add(1)
		if tm.Kind != "exhausted" || e.EventId != env.EventId {
			t.Errorf("terminal=%+v", tm)
		}
		return nil
	}
	if ok := kafkax.ProcessForTest(b2, context.Background(), rec(b)); !ok {
		t.Fatal("exhausted event must be committable after parking")
	}
	// MaxAttempts (3) is counted across the restart, not per process lifetime: 1 failure before the crash, the
	// interrupted attempt is not charged, and the new process only gets the remaining 2 charged failures.
	if got := calls.Load(); got != 4 {
		t.Fatalf("handler ran %d times across the restart; want 4 (3 charged + 1 interrupted)", got)
	}
	if n := count(t, store, `SELECT count(*) FROM dead_letters WHERE attempts=3`); n != 1 {
		t.Fatalf("dead letter should record 3 charged attempts")
	}
	if terminal.Load() != 1 {
		t.Fatal("terminal hook did not run exactly once")
	}
	if n := count(t, store, `SELECT count(*) FROM dead_letters WHERE kind='exhausted' AND settled_at IS NOT NULL`); n != 1 {
		t.Fatalf("settled exhausted dead letters=%d", n)
	}
	if n := count(t, store, `SELECT count(*) FROM consumer_retries`); n != 0 {
		t.Fatalf("retry row not cleared: %d", n)
	}
}

func TestSuccessAfterRetryClearsState(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	_, b := envelope(t)
	var calls atomic.Int32
	c := newConsumer(store, func(context.Context, *eventsv1.Envelope) error {
		if calls.Add(1) < 3 {
			return errors.New("transient")
		}
		return nil
	})
	c.Policy.MaxAttempts = 5
	if !kafkax.ProcessForTest(c, context.Background(), rec(b)) {
		t.Fatal("want committable")
	}
	if n := count(t, store, `SELECT count(*) FROM consumer_retries`) + count(t, store, `SELECT count(*) FROM dead_letters`); n != 0 {
		t.Fatalf("leftover state rows=%d", n)
	}
}

func TestUndecodableAndHookFailureAreParked(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	c := newConsumer(store, func(context.Context, *eventsv1.Envelope) error { t.Error("handler must not run"); return nil })
	if !kafkax.ProcessForTest(c, context.Background(), rec([]byte{0xff, 0xff, 0xff})) {
		t.Fatal("undecodable record should be parked and committable")
	}
	if n := count(t, store, `SELECT count(*) FROM dead_letters WHERE kind='undecodable' AND event_id IS NULL`); n != 1 {
		t.Fatalf("undecodable dead letters=%d", n)
	}
	// terminal hook failing transiently is retried, then succeeds
	_, b := envelope(t)
	var hook atomic.Int32
	c2 := newConsumer(store, func(context.Context, *eventsv1.Envelope) error { return kafkax.Permanent(errors.New("nope")) })
	c2.OnTerminal = func(context.Context, *eventsv1.Envelope, kafkax.Terminal) error {
		if hook.Add(1) < 3 {
			return errors.New("settlement db down")
		}
		return nil
	}
	if !kafkax.ProcessForTest(c2, context.Background(), rec(b)) || hook.Load() != 3 {
		t.Fatalf("hook calls=%d", hook.Load())
	}
}

// A replay addressed to one consumer group must not run in any other group.
func TestReplayTargetsOnlyTheNamedGroup(t *testing.T) {
	store := messaging.NewStore(mtest.Pool(t))
	_, b := envelope(t)
	var calls atomic.Int32
	other := newConsumer(store, func(context.Context, *eventsv1.Envelope) error { calls.Add(1); return nil })
	r := rec(b)
	r.Headers = []kgo.RecordHeader{{Key: kafkax.HeaderTarget, Value: []byte("ai")}, {Key: kafkax.HeaderReplayID, Value: []byte("r1")}}
	if !kafkax.ProcessForTest(other, context.Background(), r) || calls.Load() != 0 {
		t.Fatalf("group g handled a replay addressed to ai (calls=%d)", calls.Load())
	}
	target := newConsumer(store, func(ctx context.Context, _ *eventsv1.Envelope) error {
		if kafkax.ReplayID(ctx) != "r1" {
			t.Errorf("replay id not propagated")
		}
		calls.Add(1)
		return nil
	})
	target.Group = "ai"
	if !kafkax.ProcessForTest(target, context.Background(), r) || calls.Load() != 1 {
		t.Fatalf("target group did not handle the replay (calls=%d)", calls.Load())
	}
}

func TestBackoffIsBoundedAndJittered(t *testing.T) {
	p := kafkax.Policy{BaseBackoff: 100 * time.Millisecond, MaxBackoff: 2 * time.Second, Jitter: 0.2}
	for n := 1; n < 30; n++ {
		d := p.Backoff(n)
		if d > 2400*time.Millisecond || d < 80*time.Millisecond {
			t.Fatalf("attempt %d backoff %s out of bounds", n, d)
		}
	}
}
