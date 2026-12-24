// Package kafkax is the thin Kafka layer (franz-go): a producer with bounded publish timeouts and a consumer-group
// runner with durable (PostgreSQL-backed) retries, dead-letter parking and rebalance-safe, per-record offset commits.
//
// Delivery contract (see docs/events.md):
//   - an offset is committed only after the record was handled successfully, OR durably parked as a dead letter
//     (a row in the service's own dead_letters table - the Kafka DLQ topic copy is published asynchronously by the
//     outbox relay, so a broker outage can never lose a parked event) AND, for terminal failures, the service's
//     OnTerminal settlement hook ran;
//   - while handling, parking or settling cannot make progress the partition is blocked (never skipped) and
//     orchhub_kafka_consumer_blocked is set;
//   - retries are counted in PostgreSQL (consumer_retries), so they survive restarts and rebalances, and there is one
//     authoritative attempt counter per (consumer, event) - handlers must not retry on their own;
//   - revoked partitions cancel the in-flight handler context and nothing further is processed or committed for them.
package kafkax

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/corr"
	"orchhub/internal/platform/metrics"
)

// ---- producer ----------------------------------------------------------------------------------------------------

// Msg is one record to publish.
type Msg struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

// Publisher is what the outbox relay needs from a producer. PublishBatch returns one error slot per message.
type Publisher interface {
	PublishBatch(ctx context.Context, msgs []Msg) []error
}

type Producer struct {
	cl      *kgo.Client
	timeout time.Duration
}

// DefaultPublishTimeout bounds a single publish (delivery of a record, including broker retries).
const DefaultPublishTimeout = 15 * time.Second

func NewProducer(brokers []string) (*Producer, error) {
	return NewProducerTimeout(brokers, DefaultPublishTimeout)
}

func NewProducerTimeout(brokers []string, timeout time.Duration) (*Producer, error) {
	if timeout <= 0 {
		timeout = DefaultPublishTimeout
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerBatchMaxBytes(1<<20),
		kgo.RecordDeliveryTimeout(timeout), kgo.ProduceRequestTimeout(timeout), kgo.ProducerLinger(5*time.Millisecond))
	if err != nil {
		return nil, err
	}
	return &Producer{cl: cl, timeout: timeout}, nil
}

func toRecord(m Msg) *kgo.Record {
	r := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
	for k, v := range m.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return r
}

// Publish sends one record and waits for the broker acknowledgement (acks=all) or the publish timeout.
func (p *Producer) Publish(ctx context.Context, topic, key string, value []byte) error {
	return p.PublishBatch(ctx, []Msg{{Topic: topic, Key: key, Value: value}})[0]
}

// PublishBatch produces msgs concurrently (per-partition order = slice order for one key) and waits for all of them.
func (p *Producer) PublishBatch(ctx context.Context, msgs []Msg) []error {
	recs := make([]*kgo.Record, len(msgs))
	for i, m := range msgs {
		recs[i] = toRecord(m)
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout+2*time.Second)
	defer cancel()
	res := p.cl.ProduceSync(ctx, recs...)
	errs := make([]error, len(msgs))
	for i, r := range res {
		errs[i] = r.Err
	}
	return errs
}

// Poison reports a publish error that retrying can never fix (record too large, invalid topic name, ...).
func Poison(err error) bool {
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return !ke.Retriable && ke != kerr.UnknownTopicOrPartition && ke != kerr.TopicAuthorizationFailed
	}
	return false
}

// Ping checks broker connectivity (readiness).
func (p *Producer) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

func (p *Producer) Close() { p.cl.Close() }

// ---- consumer ----------------------------------------------------------------------------------------------------

// Handler processes one event. Returning an error triggers a durable retry; wrap with Permanent to dead-letter at once.
type Handler func(ctx context.Context, env *eventsv1.Envelope) error

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks an error as non-retryable (the event is dead-lettered immediately).
func Permanent(err error) error { return permanent{err} }

// IsPermanent reports whether err (or anything it wraps) was marked Permanent.
func IsPermanent(err error) bool { var p permanent; return errors.As(err, &p) }

// Header names used on replayed records. A record carrying target-consumer is handled only by that consumer group.
const (
	HeaderTarget   = "target-consumer"
	HeaderReplayID = "replay-id"
)

type replayKey struct{}

// ReplayID returns the id of the dead-letter replay that produced this delivery ("" for normal traffic). Handlers
// that keep their own idempotency state may use it to let a deliberate replay re-run effects that earlier failed.
func ReplayID(ctx context.Context) string { s, _ := ctx.Value(replayKey{}).(string); return s }

// WithReplayID marks ctx as a dead-letter replay delivery (the consumer does this from the replay-id header; tests may too).
func WithReplayID(ctx context.Context, id string) context.Context { return context.WithValue(ctx, replayKey{}, id) }

// Policy is the single retry policy of a consumer.
type Policy struct {
	MaxAttempts int           // handler attempts before the event is dead-lettered (default 6)
	BaseBackoff time.Duration // delay after the first failure (default 500ms), doubled per attempt
	MaxBackoff  time.Duration // cap (default 30s)
	Jitter      float64       // +- fraction (default 0.2)
}

func (p Policy) withDefaults() Policy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 6
	}
	if p.BaseBackoff <= 0 {
		p.BaseBackoff = 500 * time.Millisecond
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = 30 * time.Second
	}
	if p.Jitter <= 0 {
		p.Jitter = 0.2
	}
	return p
}

// Backoff is the bounded exponential delay with jitter that follows failed attempt n (n>=1).
func (p Policy) Backoff(n int) time.Duration {
	p = p.withDefaults()
	d := p.BaseBackoff
	for i := 1; i < n && d < p.MaxBackoff; i++ {
		d *= 2
	}
	if d > p.MaxBackoff {
		d = p.MaxBackoff
	}
	j := 1 + p.Jitter*(2*rand.Float64()-1)
	return time.Duration(float64(d) * j)
}

// RetryState is the durable retry record of one event.
type RetryState struct {
	Attempts      int
	NextAttemptAt time.Time
}

// DeadLetter is a parked event.
type DeadLetter struct {
	Consumer  string
	Topic     string
	Partition int32
	Offset    int64
	EventID   string // empty for undecodable records
	UserID    string
	Type      string
	Kind      string // permanent | exhausted | undecodable
	Error     string
	Attempts  int
	Payload   []byte
	ReplayOf  int64 // dead_letters.id this delivery replayed (0 = none)
}

// Store is the durable state of a consumer (PostgreSQL in services: platform/messaging.PGStore).
type Store interface {
	RetryState(ctx context.Context, consumer, eventID string) (RetryState, error)
	RecordFailure(ctx context.Context, consumer, eventID, errMsg string, next time.Time) (attempts int, err error)
	ClearRetry(ctx context.Context, consumer, eventID string) error
	// Park durably records the dead letter. It is idempotent on (consumer, topic, partition, offset).
	Park(ctx context.Context, d DeadLetter) (id int64, err error)
	MarkSettled(ctx context.Context, id int64) error
}

// Terminal describes why an event is being given up on; OnTerminal receives it.
type Terminal struct {
	Kind     string // permanent | exhausted
	Cause    error
	Attempts int
}

type tp struct {
	t string
	p int32
}

type Consumer struct {
	Brokers []string
	Group   string
	Topics  []string
	Handler Handler
	Store   Store
	Policy  Policy
	// OnTerminal settles the domain effect of an event that will never be processed (e.g. tells an execution the
	// message failed). It runs after the dead letter is durably parked and before the offset is committed; it must be
	// idempotent. Transient failures of the hook are retried a bounded number of times.
	OnTerminal func(ctx context.Context, env *eventsv1.Envelope, t Terminal) error
	Log        *slog.Logger

	mu        sync.Mutex
	revoked   map[tp]bool
	cancels   map[tp]context.CancelFunc
	inflight  map[tp]chan struct{}
	committed map[tp]int64
	cl        *kgo.Client
	blocked   time.Time // non-zero while the consumer cannot make progress
}

const hookAttempts = 8

func (c *Consumer) label() []string { return []string{"group", c.Group} }

func (c *Consumer) init() {
	c.Policy = c.Policy.withDefaults()
	if c.Log == nil {
		c.Log = slog.Default()
	}
	c.revoked, c.cancels, c.inflight, c.committed = map[tp]bool{}, map[tp]context.CancelFunc{}, map[tp]chan struct{}{}, map[tp]int64{}
}

// Check is a readiness check: unhealthy while the consumer has been unable to make progress for a while
// (e.g. cannot persist a dead letter), so the condition is visible instead of silent.
func (c *Consumer) Check(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.blocked.IsZero() && time.Since(c.blocked) > time.Minute {
		return fmt.Errorf("consumer %s blocked for %s", c.Group, time.Since(c.blocked).Round(time.Second))
	}
	return nil
}

func (c *Consumer) setBlocked(b bool) {
	c.mu.Lock()
	switch {
	case b && c.blocked.IsZero():
		c.blocked = time.Now()
	case !b:
		c.blocked = time.Time{}
	}
	c.mu.Unlock()
	v := 0.0
	if b {
		v = 1
	}
	metrics.Default.Set("orchhub_kafka_consumer_blocked", v, c.label()...)
}

// Run blocks until ctx is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	c.init()
	if c.Store == nil {
		return errors.New("kafkax: Consumer.Store is required")
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.Brokers...), kgo.ConsumerGroup(c.Group), kgo.ConsumeTopics(c.Topics...),
		kgo.AllowAutoTopicCreation(), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(30*time.Second), kgo.RebalanceTimeout(90*time.Second),
		kgo.Balancers(kgo.CooperativeStickyBalancer(), kgo.RangeBalancer()),
		kgo.OnPartitionsAssigned(c.onAssigned), kgo.OnPartitionsRevoked(c.onRevoked), kgo.OnPartitionsLost(c.onRevoked))
	if err != nil {
		return err
	}
	c.cl = cl
	defer cl.Close()
	go c.lagLoop(ctx)
	for {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.Log.Warn("kafka fetch", "topic", t, "partition", p, "err", err)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			if ctx.Err() != nil {
				return
			}
			c.handleRecord(ctx, r)
		})
	}
}

func (c *Consumer) onAssigned(_ context.Context, _ *kgo.Client, m map[string][]int32) {
	c.mu.Lock()
	for t, ps := range m {
		for _, p := range ps {
			delete(c.revoked, tp{t, p})
		}
	}
	c.mu.Unlock()
}

// onRevoked cancels the in-flight handler of every partition that is being taken away and waits (bounded) for it to
// stop, so the new owner never races a half-finished record and nothing further is committed for these partitions.
func (c *Consumer) onRevoked(_ context.Context, _ *kgo.Client, m map[string][]int32) {
	var waits []chan struct{}
	c.mu.Lock()
	for t, ps := range m {
		for _, p := range ps {
			k := tp{t, p}
			c.revoked[k] = true
			if cancel := c.cancels[k]; cancel != nil {
				cancel()
			}
			if ch := c.inflight[k]; ch != nil {
				waits = append(waits, ch)
			}
		}
	}
	c.mu.Unlock()
	deadline := time.After(20 * time.Second)
	for _, ch := range waits {
		select {
		case <-ch:
		case <-deadline:
			c.Log.Warn("revoked partition handler did not stop in time", "group", c.Group)
			return
		}
	}
}

func (c *Consumer) handleRecord(ctx context.Context, r *kgo.Record) {
	k := tp{r.Topic, r.Partition}
	c.mu.Lock()
	if c.revoked[k] {
		c.mu.Unlock()
		return // partition no longer ours: the new owner re-reads from the last committed offset
	}
	pctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.cancels[k], c.inflight[k] = cancel, done
	c.mu.Unlock()
	ok := c.process(pctx, r)
	cancel()
	c.mu.Lock()
	delete(c.cancels, k)
	delete(c.inflight, k)
	revoked := c.revoked[k]
	c.mu.Unlock()
	close(done)
	if !ok || revoked {
		return // not handled (shutdown / revoked): the offset stays where it was
	}
	c.commit(ctx, r)
}

// commit commits one handled record, retrying briefly. A commit failure never skips ahead on its own: the next
// successful commit of a later record covers this one, and a crash only causes an idempotent re-delivery.
func (c *Consumer) commit(ctx context.Context, r *kgo.Record) {
	var err error
	for i := 0; i < 4; i++ {
		if err = c.cl.CommitRecords(ctx, r); err == nil {
			c.mu.Lock()
			c.committed[tp{r.Topic, r.Partition}] = r.Offset + 1
			c.mu.Unlock()
			return
		}
		if ctx.Err() != nil {
			return
		}
		time.Sleep(time.Duration(100*(i+1)) * time.Millisecond)
	}
	metrics.Default.Inc("orchhub_kafka_commit_failures_total", c.label()...)
	c.Log.Warn("kafka offset commit failed; the record may be re-delivered (handlers are idempotent)", "group", c.Group,
		"topic", r.Topic, "partition", r.Partition, "offset", r.Offset, "err", err)
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// process handles one record to a terminal state: handled, skipped, or parked. It returns false only when ctx ended
// first (shutdown / partition revoked) - the caller must then NOT commit.
func (c *Consumer) process(ctx context.Context, r *kgo.Record) bool {
	lbl := append(c.label(), "topic", r.Topic)
	if target := header(r, HeaderTarget); target != "" && target != c.Group {
		metrics.Default.Inc("orchhub_kafka_records_total", append(lbl, "result", "skipped_target")...)
		return true // a replay addressed to another consumer group
	}
	var env eventsv1.Envelope
	if err := proto.Unmarshal(r.Value, &env); err != nil {
		return c.terminal(ctx, r, nil, "undecodable", fmt.Errorf("undecodable envelope: %w", err), 0)
	}
	hctx := corr.With(ctx, env.CorrelationId)
	if id := header(r, HeaderReplayID); id != "" {
		hctx = context.WithValue(hctx, replayKey{}, id)
	}
	local := 0 // attempts counted locally while the store is unavailable
	for {
		st, err := c.Store.RetryState(ctx, c.Group, env.EventId)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			c.setBlocked(true)
			c.Log.Warn("retry state unavailable; waiting", "group", c.Group, "err", err)
			if !sleepCtx(ctx, c.Policy.Backoff(3)) {
				return false
			}
			continue
		}
		c.setBlocked(false)
		if st.Attempts < local {
			st.Attempts = local
		}
		if !sleepCtx(ctx, time.Until(st.NextAttemptAt)) {
			return false
		}
		herr := c.Handler(hctx, &env)
		if herr == nil {
			if st.Attempts > 0 {
				c.Store.ClearRetry(ctx, c.Group, env.EventId) // best effort; pruned by housekeeping otherwise
			}
			metrics.Default.Inc("orchhub_kafka_records_total", append(lbl, "result", "ok")...)
			return true
		}
		if ctx.Err() != nil {
			return false // cancelled mid-handling: neither a failure nor a success
		}
		if IsPermanent(herr) {
			return c.terminal(ctx, r, &env, "permanent", herr, st.Attempts+1)
		}
		next := time.Now().Add(c.Policy.Backoff(st.Attempts + 1))
		attempts, serr := c.Store.RecordFailure(ctx, c.Group, env.EventId, truncate(herr.Error(), 1000), next)
		if serr != nil {
			if ctx.Err() != nil {
				return false
			}
			local = st.Attempts + 1
			attempts = local
			c.Log.Warn("could not persist retry state; counting locally", "group", c.Group, "err", serr)
		}
		metrics.Default.Inc("orchhub_kafka_retries_total", c.label()...)
		if attempts >= c.Policy.MaxAttempts {
			return c.terminal(ctx, r, &env, "exhausted", herr, attempts)
		}
		c.Log.Warn("event handler failed; will retry", "group", c.Group, "type", env.Type, "event_id", env.EventId,
			"attempt", attempts, "max", c.Policy.MaxAttempts, "err", herr)
	}
}

// terminal parks the event durably, runs the settlement hook, and returns true when the offset may advance.
func (c *Consumer) terminal(ctx context.Context, r *kgo.Record, env *eventsv1.Envelope, kind string, cause error, attempts int) bool {
	d := DeadLetter{Consumer: c.Group, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Kind: kind,
		Error: truncate(cause.Error(), 1000), Attempts: attempts, Payload: r.Value}
	if env != nil {
		d.EventID, d.UserID, d.Type = env.EventId, env.UserId, env.Type
	}
	if v := header(r, "replay-of"); v != "" {
		d.ReplayOf, _ = strconv.ParseInt(v, 10, 64)
	}
	var id int64
	for n := 1; ; n++ {
		var err error
		if id, err = c.Store.Park(ctx, d); err == nil {
			break
		}
		if ctx.Err() != nil {
			return false
		}
		// Never advance past an event that is neither processed nor durably parked: block and surface it.
		c.setBlocked(true)
		c.Log.Error("cannot persist dead letter; partition blocked until it can", "group", c.Group, "topic", r.Topic,
			"partition", r.Partition, "offset", r.Offset, "err", err)
		if !sleepCtx(ctx, c.Policy.Backoff(n)) {
			return false
		}
	}
	c.setBlocked(false)
	c.Log.Error("event dead-lettered", "group", c.Group, "kind", kind, "topic", r.Topic, "partition", r.Partition,
		"offset", r.Offset, "event_type", d.Type, "event_id", d.EventID, "attempts", attempts, "err", cause)
	metrics.Default.Inc("orchhub_kafka_dlq_parked_total", append(c.label(), "kind", kind)...)
	metrics.Default.Inc("orchhub_kafka_records_total", append(c.label(), "topic", r.Topic, "result", "dead")...)
	if env != nil && c.OnTerminal != nil {
		settled := false
		for n := 1; n <= hookAttempts; n++ {
			if err := c.OnTerminal(ctx, env, Terminal{Kind: kind, Cause: cause, Attempts: attempts}); err == nil {
				settled = true
				break
			} else if ctx.Err() != nil {
				return false
			} else {
				c.Log.Warn("terminal settlement failed; retrying", "group", c.Group, "event_id", env.EventId, "attempt", n, "err", err)
			}
			if !sleepCtx(ctx, c.Policy.Backoff(n)) {
				return false
			}
		}
		if settled {
			c.Store.MarkSettled(ctx, id)
		} else {
			metrics.Default.Inc("orchhub_kafka_dlq_unsettled_total", c.label()...)
			c.Log.Error("terminal settlement gave up; dead letter stays unsettled for operators", "group", c.Group, "dead_letter", id)
		}
	}
	if env != nil {
		c.Store.ClearRetry(ctx, c.Group, env.EventId)
	}
	return true
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// lagLoop publishes consumer lag per assigned partition (end offset - committed offset).
func (c *Consumer) lagLoop(ctx context.Context) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.collectLag(ctx)
		}
	}
}

func (c *Consumer) collectLag(ctx context.Context) {
	cctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cur := c.cl.CommittedOffsets()
	parts := map[string][]int32{}
	// partitions this member owns = those it has committed to or is currently assigned (committed map covers both)
	for t, ps := range cur {
		for p := range ps {
			parts[t] = append(parts[t], p)
		}
	}
	if len(parts) == 0 {
		return
	}
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	for t, ps := range parts {
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = t
		for _, p := range ps {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Partition, rp.Timestamp, rp.CurrentLeaderEpoch = p, -1, -1
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
	}
	resp, err := req.RequestWith(cctx, c.cl)
	if err != nil {
		return
	}
	metrics.Default.Reset("orchhub_kafka_consumer_lag")
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				continue
			}
			committed := int64(0)
			if eo, ok := cur[t.Topic][p.Partition]; ok {
				committed = eo.Offset
			}
			lag := p.Offset - committed
			if lag < 0 {
				lag = 0
			}
			metrics.Default.Set("orchhub_kafka_consumer_lag", float64(lag), "group", c.Group, "topic", t.Topic, "partition", strconv.Itoa(int(p.Partition)))
		}
	}
}

// PolicyFromEnv reads KAFKA_MAX_ATTEMPTS, KAFKA_RETRY_BASE_MS and KAFKA_RETRY_MAX_SECONDS (zero values = defaults).
func PolicyFromEnv() Policy {
	geti := func(k string) int { n, _ := strconv.Atoi(os.Getenv(k)); return n }
	return Policy{MaxAttempts: geti("KAFKA_MAX_ATTEMPTS"), BaseBackoff: time.Duration(geti("KAFKA_RETRY_BASE_MS")) * time.Millisecond,
		MaxBackoff: time.Duration(geti("KAFKA_RETRY_MAX_SECONDS")) * time.Second}
}

// PublishTimeoutFromEnv reads KAFKA_PUBLISH_TIMEOUT_SECONDS (default DefaultPublishTimeout).
func PublishTimeoutFromEnv() time.Duration {
	if n, _ := strconv.Atoi(os.Getenv("KAFKA_PUBLISH_TIMEOUT_SECONDS")); n > 0 {
		return time.Duration(n) * time.Second
	}
	return DefaultPublishTimeout
}

// TopicIDs returns the broker's current id of each topic. Ids change when a topic is recreated (e.g. after the broker's
// volume was lost), which services use to detect permanent broker data loss.
func (p *Producer) TopicIDs(ctx context.Context, topics []string) (map[string]string, error) {
	req := kmsg.NewPtrMetadataRequest()
	for _, t := range topics {
		rt := kmsg.NewMetadataRequestTopic()
		name := t
		rt.Topic = &name
		req.Topics = append(req.Topics, rt)
	}
	resp, err := req.RequestWith(ctx, p.cl)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, t := range resp.Topics {
		if t.Topic == nil || t.ErrorCode != 0 {
			continue
		}
		out[*t.Topic] = fmt.Sprintf("%x", t.TopicID)
	}
	return out, nil
}
