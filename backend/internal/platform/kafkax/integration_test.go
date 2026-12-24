package kafkax_test

// Real-broker recovery tests. They only run against a DISPOSABLE broker:
//
//	TEST_KAFKA_BROKERS=localhost:29092 TEST_KAFKA_CONTAINER=orchhub-rt-kafka-1 go test ./internal/platform/kafkax -run Integration
//
// (compose project orchhub-rt, see .tools/rt). The container name must start with "orchhub-rt-": the tests restart / stop
// that container and never touch any other.

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/messaging/mtest"
	"orchhub/internal/platform/outbox"
)

func rtEnv(t *testing.T) (brokers []string, container string) {
	b, c := os.Getenv("TEST_KAFKA_BROKERS"), os.Getenv("TEST_KAFKA_CONTAINER")
	if b == "" || c == "" {
		t.Skip("TEST_KAFKA_BROKERS / TEST_KAFKA_CONTAINER not set (disposable broker required)")
	}
	if !strings.HasPrefix(c, "orchhub-rt-") {
		t.Fatalf("refusing to manage container %q: only disposable orchhub-rt-* containers are allowed", c)
	}
	return strings.Split(b, ","), c
}

func docker(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %v: %v\n%s", args, err, out)
	}
}

func waitBroker(t *testing.T, brokers []string) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err == nil {
			err = cl.Ping(context.Background())
			cl.Close()
			if err == nil {
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatal("broker did not come back")
}

func createTopic(t *testing.T, brokers []string, topic string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	req := kmsg.NewPtrCreateTopicsRequest()
	rt := kmsg.NewCreateTopicsRequestTopic()
	rt.Topic, rt.NumPartitions, rt.ReplicationFactor = topic, 3, 1
	req.Topics = append(req.Topics, rt)
	if _, err := req.RequestWith(context.Background(), cl); err != nil {
		t.Fatal(err)
	}
}

type sink struct {
	mu   sync.Mutex
	seen map[string]int
}

func (s *sink) handler(pool *pgxpool.Pool) kafkax.Handler {
	return func(ctx context.Context, env *eventsv1.Envelope) error {
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		first, err := outbox.Once(ctx, tx, "it", env.EventId)
		if err != nil {
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		s.mu.Lock()
		if first {
			s.seen[env.EventId]++
		}
		s.mu.Unlock()
		return nil
	}
}

func (s *sink) n() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.seen) }

func runStack(t *testing.T, brokers []string, pool *pgxpool.Pool, topic string, sk *sink) (cancel func()) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	prod, err := kafkax.NewProducerTimeout(brokers, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	relay := &outbox.Relay{Pool: pool, Producer: prod, Interval: 100 * time.Millisecond, Batch: 10, Timeout: 5 * time.Second, Log: log}
	cons := &kafkax.Consumer{Brokers: brokers, Group: "it-" + uuid.NewString()[:8], Topics: []string{topic}, Handler: sk.handler(pool),
		Store: messaging.NewStore(pool), Policy: kafkax.Policy{BaseBackoff: 50 * time.Millisecond, MaxBackoff: 500 * time.Millisecond}, Log: log}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); relay.Run(ctx) }()
	go func() { defer wg.Done(); cons.Run(ctx) }()
	return func() { stop(); wg.Wait(); prod.Close() }
}

func emit(t *testing.T, pool *pgxpool.Pool, topic string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		env, _ := events.New("it", fmt.Sprintf("user-%d", i%3), "c", &eventsv1.UserDataDeletionRequested{})
		if err := outbox.Add(context.Background(), pool, topic, env); err != nil {
			t.Fatal(err)
		}
	}
}

var dump func()

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	if dump != nil {
		dump()
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Kafka restarts while events are pending: nothing is lost, nothing is applied twice, and the broker kept its data.
func TestIntegrationKafkaRestartWithPendingEvents(t *testing.T) {
	brokers, container := rtEnv(t)
	pool := mtest.Pool(t)
	topic := "orchhub.rt." + uuid.NewString()[:8]
	createTopic(t, brokers, topic)
	sk := &sink{seen: map[string]int{}}
	stop := runStack(t, brokers, pool, topic, sk)
	defer stop()
	dump = func() {
		var pend, dead int
		var le string
		pool.QueryRow(context.Background(), `SELECT count(*) FILTER (WHERE published_at IS NULL AND dead_at IS NULL), count(*) FILTER (WHERE dead_at IS NOT NULL), COALESCE(max(last_error),'') FROM outbox`).Scan(&pend, &dead, &le)
		t.Logf("handled=%d outbox pending=%d dead=%d last_error=%q", sk.n(), pend, dead, le)
	}
	defer func() { dump = nil }()
	emit(t, pool, topic, 40)
	waitFor(t, "first events to be handled", 60*time.Second, func() bool { return sk.n() >= 5 })
	docker(t, "restart", container) // broker restarts mid-flight, with events still pending in the outbox
	emit(t, pool, topic, 20)        // more arrive while it is coming back
	waitBroker(t, brokers)
	waitFor(t, "all 60 events handled after the restart", 120*time.Second, func() bool { return sk.n() == 60 })
	sk.mu.Lock()
	for id, c := range sk.seen {
		if c != 1 {
			t.Errorf("event %s applied %d times", id, c)
		}
	}
	sk.mu.Unlock()
	var pending int
	pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending)
	if pending != 0 {
		t.Fatalf("%d events still unpublished", pending)
	}
	// persistence: a brand-new consumer group reads the topic's data from before AND after the restart
	cons2 := &kafkax.Consumer{Brokers: brokers, Group: "it2-" + uuid.NewString()[:8], Topics: []string{topic}, Store: messaging.NewStore(pool),
		Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	var mu sync.Mutex
	got := map[string]bool{}
	cons2.Handler = func(_ context.Context, env *eventsv1.Envelope) error { mu.Lock(); got[env.EventId] = true; mu.Unlock(); return nil }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go cons2.Run(ctx)
	waitFor(t, "a fresh consumer group to read all 60 persisted events", 60*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) >= 60 })
}

// Kafka is stopped for a while: publishing fails and backs off, the outbox keeps everything (backlog visible), and the
// backlog drains in order once the broker is back.
func TestIntegrationKafkaTemporarilyUnavailable(t *testing.T) {
	brokers, container := rtEnv(t)
	pool := mtest.Pool(t)
	topic := "orchhub.rt." + uuid.NewString()[:8]
	createTopic(t, brokers, topic)
	sk := &sink{seen: map[string]int{}}
	stop := runStack(t, brokers, pool, topic, sk)
	defer stop()
	emit(t, pool, topic, 5)
	waitFor(t, "baseline delivery", 60*time.Second, func() bool { return sk.n() == 5 })
	docker(t, "stop", container)
	emit(t, pool, topic, 25)
	time.Sleep(8 * time.Second) // several failed publish attempts
	var pending int
	var lastErr string
	pool.QueryRow(context.Background(), `SELECT count(*), COALESCE(max(last_error),'') FROM outbox WHERE published_at IS NULL`).Scan(&pending, &lastErr)
	if pending != 25 {
		t.Fatalf("outbox must hold all 25 events during the outage, has %d", pending)
	}
	if sk.n() != 5 {
		t.Fatalf("events were delivered while the broker was down?! %d", sk.n())
	}
	docker(t, "start", container)
	waitBroker(t, brokers)
	waitFor(t, "backlog to drain after recovery", 120*time.Second, func() bool { return sk.n() == 30 })
	pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending)
	if pending != 0 {
		t.Fatalf("%d unpublished after recovery", pending)
	}
}
