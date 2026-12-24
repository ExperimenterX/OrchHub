// Package outbox implements the transactional outbox (producer side) and inbox (consumer side) used for
// reliable, idempotent Kafka messaging. Every service keeps its own `outbox` and `inbox` tables in its
// own schema (DDL: that service's migrations 001 + 010_messaging.sql, canonical copy in platform/messaging):
//
//	outbox(id bigserial, topic, key, event_id uuid UNIQUE, payload, created_at, published_at,
//	       attempts, locked_by, lease_expires_at, last_error, dead_at)
//	inbox(consumer, event_id, received_at, PRIMARY KEY (consumer, event_id))
//
// Producers call Add inside the same transaction as the state change; the Relay publishes afterwards (at-least-once).
// The relay never holds a database transaction while talking to Kafka: it CLAIMS rows under a short lease (one short
// transaction), publishes them with a bounded timeout, then ACKNOWLEDGES each one. A relay that crashes mid-publish
// simply lets its lease expire and the rows are claimed again (consumers de-duplicate by event_id through the inbox).
// Per-key (user) order is preserved: a row is only claimable while no earlier unpublished row of the same key is
// leased, and one claim batch is published in id order.
package outbox

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/metrics"
	"orchhub/internal/platform/pg"
)

// Add stores env for publication on topic, atomically with the caller's transaction.
func Add(ctx context.Context, tx pg.DBTX, topic string, env *eventsv1.Envelope) error {
	b, err := proto.Marshal(env)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox(topic,key,event_id,payload) VALUES($1,$2,$3,$4) ON CONFLICT (event_id) DO NOTHING`,
		topic, env.UserId, uuid.MustParse(env.EventId), b)
	return err
}

// Emit builds an envelope from payload and Adds it.
func Emit(ctx context.Context, tx pg.DBTX, producer, topic, userID, correlationID string, payload proto.Message) error {
	env, err := events.New(producer, userID, correlationID, payload)
	if err != nil {
		return err
	}
	return Add(ctx, tx, topic, env)
}

// EmitScoped is Emit with the orchestrator instance / execution context on the envelope.
func EmitScoped(ctx context.Context, tx pg.DBTX, producer, topic, userID, correlationID string, sc events.Scope, payload proto.Message) error {
	env, err := events.NewScoped(producer, userID, correlationID, sc, payload)
	if err != nil {
		return err
	}
	return Add(ctx, tx, topic, env)
}

// Once records that `consumer` handled event_id. It returns false when the event was already handled
// (duplicate delivery), in which case the caller must skip its side effects.
func Once(ctx context.Context, tx pg.DBTX, consumer, eventID string) (bool, error) {
	tag, err := tx.Exec(ctx, `INSERT INTO inbox(consumer,event_id) VALUES($1,$2) ON CONFLICT DO NOTHING`, consumer, eventID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Retention controls housekeeping. Every window is configurable (see FromEnv); the defaults are chosen so cleanup can
// never undermine de-duplication or recovery:
//   - published outbox rows are kept longer than any reconcile horizon (default 72h);
//   - inbox rows are kept longer than the Kafka topic retention (default 10 days vs 7 days), because a record can be
//     re-delivered as long as it is still on the topic;
//   - dead letters are kept until discarded + DeadLetterAfter; retry rows are only dropped when long idle.
type Retention struct {
	Outbox         time.Duration
	Inbox          time.Duration
	KafkaRetention time.Duration // topic retention; Inbox is clamped to at least KafkaRetention + InboxMargin
	Retry          time.Duration
	DeadLetter     time.Duration // discarded dead letters only
}

const InboxMargin = 24 * time.Hour

func (r Retention) withDefaults() Retention {
	if r.Outbox <= 0 {
		r.Outbox = 72 * time.Hour
	}
	if r.KafkaRetention <= 0 {
		r.KafkaRetention = 7 * 24 * time.Hour
	}
	if r.Inbox <= 0 {
		r.Inbox = 10 * 24 * time.Hour
	}
	if min := r.KafkaRetention + InboxMargin; r.Inbox < min {
		r.Inbox = min
	}
	if r.Retry <= 0 {
		r.Retry = 14 * 24 * time.Hour
	}
	if r.DeadLetter <= 0 {
		r.DeadLetter = 90 * 24 * time.Hour
	}
	return r
}

func envDur(key string, unit time.Duration, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			return time.Duration(n * float64(unit))
		}
	}
	return def
}

// RetentionFromEnv reads OUTBOX_RETENTION_HOURS, INBOX_RETENTION_DAYS, KAFKA_RETENTION_DAYS, RETRY_RETENTION_DAYS and
// DEAD_LETTER_RETENTION_DAYS.
func RetentionFromEnv() Retention {
	return Retention{
		Outbox:         envDur("OUTBOX_RETENTION_HOURS", time.Hour, 0),
		Inbox:          envDur("INBOX_RETENTION_DAYS", 24*time.Hour, 0),
		KafkaRetention: envDur("KAFKA_RETENTION_DAYS", 24*time.Hour, 0),
		Retry:          envDur("RETRY_RETENTION_DAYS", 24*time.Hour, 0),
		DeadLetter:     envDur("DEAD_LETTER_RETENTION_DAYS", 24*time.Hour, 0),
	}.withDefaults()
}

// Relay publishes the outbox (and the dead-letter copies for the DLQ topic) to Kafka. Safe to run in several replicas.
type Relay struct {
	Pool     *pgxpool.Pool
	Producer kafkax.Publisher
	Interval time.Duration // poll interval (default 300ms)
	Batch    int           // rows per claim (default 100)
	Lease    time.Duration // claim lease (default 45s; always > publish timeout)
	Timeout  time.Duration // bounded publish timeout per batch (default kafkax.DefaultPublishTimeout)
	Retain   Retention
	Log      *slog.Logger
	// Extra runs with the periodic housekeeping (services prune their own domain tables here).
	Extra func(ctx context.Context)

	id string
}

func (r *Relay) defaults() {
	if r.Interval == 0 {
		r.Interval = 300 * time.Millisecond
	}
	if r.Batch == 0 {
		r.Batch = 100
	}
	if r.Timeout == 0 {
		r.Timeout = kafkax.DefaultPublishTimeout
	}
	if r.Lease == 0 {
		r.Lease = 45 * time.Second
	}
	if r.Lease < 2*r.Timeout {
		r.Lease = 2 * r.Timeout
	}
	r.Retain = r.Retain.withDefaults()
	if r.Log == nil {
		r.Log = slog.Default()
	}
	if r.id == "" {
		b := make([]byte, 4)
		rand.Read(b)
		h, _ := os.Hostname()
		r.id = fmt.Sprintf("%s-%d-%s", h, os.Getpid(), hex.EncodeToString(b))
	}
}

// Row is a claimed outbox row.
type Row struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

// Claim leases up to Batch publishable rows in id order. It runs one short transaction (no Kafka I/O inside).
func (r *Relay) Claim(ctx context.Context) ([]Row, error) {
	r.defaults()
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// serialise claimers of this service so per-key ordering holds with several relay replicas
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('outbox-claim'))`); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT o.id, o.topic, o.key, o.payload FROM outbox o
		WHERE o.published_at IS NULL AND o.dead_at IS NULL AND (o.lease_expires_at IS NULL OR o.lease_expires_at < now())
		  AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.key=o.key AND p.id<o.id AND p.published_at IS NULL AND p.dead_at IS NULL
		                  AND p.lease_expires_at >= now())
		ORDER BY o.id LIMIT $1`, r.Batch)
	if err != nil {
		return nil, err
	}
	var out []Row
	var ids []int64
	for rows.Next() {
		var x Row
		if err := rows.Scan(&x.ID, &x.Topic, &x.Key, &x.Payload); err != nil {
			rows.Close()
			return nil, err
		}
		out = append(out, x)
		ids = append(ids, x.ID)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE outbox SET locked_by=$2, lease_expires_at=now()+make_interval(secs => $3::float8), attempts=attempts+1 WHERE id = ANY($1)`,
		ids, r.id, r.Lease.Seconds()); err != nil {
		return nil, err
	}
	return out, tx.Commit(ctx)
}

// FlushOnce claims one batch, publishes it outside any transaction and acknowledges / releases each row. It returns
// the number of rows published and the first publish error (rows that failed stay unpublished and are retried).
func (r *Relay) FlushOnce(ctx context.Context) (int, error) {
	r.defaults()
	batch, err := r.Claim(ctx)
	if err != nil || len(batch) == 0 {
		return 0, err
	}
	msgs := make([]kafkax.Msg, len(batch))
	for i, b := range batch {
		msgs[i] = kafkax.Msg{Topic: b.Topic, Key: b.Key, Value: b.Payload}
	}
	pctx, cancel := context.WithTimeout(ctx, r.Timeout+3*time.Second)
	errs := r.Producer.PublishBatch(pctx, msgs)
	cancel()
	ctx = context.WithoutCancel(ctx) // finish bookkeeping even if shutting down
	var okIDs []int64
	var first error
	for i, b := range batch {
		if errs[i] == nil {
			okIDs = append(okIDs, b.ID)
			continue
		}
		if first == nil {
			first = errs[i]
		}
		metrics.Default.Inc("orchhub_outbox_publish_failures_total")
		poison := kafkax.Poison(errs[i])
		if _, e := r.Pool.Exec(ctx, `UPDATE outbox SET locked_by=NULL, lease_expires_at=NULL, last_error=$3,
			dead_at=CASE WHEN $4 THEN now() ELSE dead_at END WHERE id=$1 AND locked_by=$2`, b.ID, r.id, trunc(errs[i].Error(), 500), poison); e != nil {
			r.Log.Warn("outbox release failed", "id", b.ID, "err", e)
		}
		if poison {
			r.Log.Error("outbox row cannot be published and was set aside", "id", b.ID, "topic", b.Topic, "err", errs[i])
		}
	}
	if len(okIDs) > 0 {
		if _, e := r.Pool.Exec(ctx, `UPDATE outbox SET published_at=now(), locked_by=NULL, lease_expires_at=NULL, last_error=NULL WHERE id = ANY($1) AND locked_by=$2`,
			okIDs, r.id); e != nil {
			// published but not acknowledged: the lease expires and the rows are published again (idempotent consumers)
			r.Log.Warn("outbox ack failed; rows will be re-published after the lease expires", "count", len(okIDs), "err", e)
			return 0, e
		}
		metrics.Default.Add("orchhub_outbox_published_total", float64(len(okIDs)))
	}
	return len(okIDs), first
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// Stats refreshes the outbox / dead-letter gauges.
func (r *Relay) Stats(ctx context.Context) {
	var pending, dead int64
	var oldest float64
	err := r.Pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE dead_at IS NULL), count(*) FILTER (WHERE dead_at IS NOT NULL),
		COALESCE(EXTRACT(EPOCH FROM now()-min(created_at) FILTER (WHERE dead_at IS NULL)),0) FROM outbox WHERE published_at IS NULL`).Scan(&pending, &dead, &oldest)
	if err == nil {
		metrics.Default.Set("orchhub_outbox_pending", float64(pending))
		metrics.Default.Set("orchhub_outbox_dead", float64(dead))
		metrics.Default.Set("orchhub_outbox_oldest_pending_age_seconds", oldest)
	}
	rows, err := r.Pool.Query(ctx, `SELECT status, count(*) FROM dead_letters GROUP BY status`)
	if err == nil {
		metrics.Default.Reset("orchhub_dead_letters")
		for rows.Next() {
			var st string
			var n int64
			if rows.Scan(&st, &n) == nil {
				metrics.Default.Set("orchhub_dead_letters", float64(n), "status", st)
			}
		}
		rows.Close()
	}
}

// PublishDeadLetters publishes dead-letter copies that are not on the DLQ topic yet.
func (r *Relay) PublishDeadLetters(ctx context.Context) (int, error) {
	r.defaults()
	rows, err := r.Pool.Query(ctx, `SELECT id, consumer, topic, partition, "offset", user_id, event_type, kind, error, payload
		FROM dead_letters WHERE published_at IS NULL ORDER BY id LIMIT 50`)
	if err != nil {
		return 0, err
	}
	type dl struct {
		id            int64
		consumer      string
		topic         string
		partition     int32
		offset        int64
		user, typ     string
		kind, errText string
		payload       []byte
	}
	var all []dl
	for rows.Next() {
		var d dl
		if err := rows.Scan(&d.id, &d.consumer, &d.topic, &d.partition, &d.offset, &d.user, &d.typ, &d.kind, &d.errText, &d.payload); err != nil {
			rows.Close()
			return 0, err
		}
		all = append(all, d)
	}
	rows.Close()
	if len(all) == 0 {
		return 0, nil
	}
	msgs := make([]kafkax.Msg, len(all))
	for i, d := range all {
		msgs[i] = kafkax.Msg{Topic: events.TopicDLQ, Key: d.user, Value: d.payload, Headers: map[string]string{
			"dlq-id": strconv.FormatInt(d.id, 10), "dlq-error": d.errText, "dlq-kind": d.kind, "dlq-group": d.consumer,
			"dlq-source": fmt.Sprintf("%s/%d/%d", d.topic, d.partition, d.offset), "event-type": d.typ}}
	}
	pctx, cancel := context.WithTimeout(ctx, r.Timeout+3*time.Second)
	errs := r.Producer.PublishBatch(pctx, msgs)
	cancel()
	n := 0
	var first error
	for i, d := range all {
		if errs[i] != nil {
			if first == nil {
				first = errs[i]
			}
			continue
		}
		if _, e := r.Pool.Exec(context.WithoutCancel(ctx), `UPDATE dead_letters SET published_at=now() WHERE id=$1`, d.id); e == nil {
			n++
		}
	}
	return n, first
}

// Housekeep prunes rows that are no longer needed for delivery, de-duplication or recovery (see Retention).
func (r *Relay) Housekeep(ctx context.Context) {
	r.defaults()
	q := []struct {
		name, sql string
		arg       time.Duration
	}{
		{"outbox", `DELETE FROM outbox WHERE id IN (SELECT id FROM outbox WHERE published_at IS NOT NULL AND published_at < now() - $1::interval LIMIT 5000)`, r.Retain.Outbox},
		{"inbox", `DELETE FROM inbox WHERE (consumer,event_id) IN (SELECT consumer,event_id FROM inbox WHERE received_at < now() - $1::interval LIMIT 5000)`, r.Retain.Inbox},
		{"consumer_retries", `DELETE FROM consumer_retries WHERE (consumer,event_id) IN (SELECT consumer,event_id FROM consumer_retries WHERE last_attempt_at < now() - $1::interval LIMIT 5000)`, r.Retain.Retry},
		{"dead_letters", `DELETE FROM dead_letters WHERE id IN (SELECT id FROM dead_letters WHERE status='discarded' AND published_at IS NOT NULL AND updated_at < now() - $1::interval LIMIT 1000)`, r.Retain.DeadLetter},
	}
	for _, x := range q {
		tag, err := r.Pool.Exec(ctx, x.sql, fmt.Sprintf("%d seconds", int(x.arg.Seconds())))
		if err != nil {
			r.Log.Warn("housekeeping", "table", x.name, "err", err)
			continue
		}
		if n := tag.RowsAffected(); n > 0 {
			r.Log.Info("housekeeping pruned rows", "table", x.name, "rows", n)
		}
	}
	if r.Extra != nil {
		r.Extra(ctx)
	}
}

// Run publishes until ctx ends. A broker outage backs the relay off (bounded) without losing anything: rows stay in
// the outbox and the backlog/age gauges expose it.
func (r *Relay) Run(ctx context.Context) error {
	r.defaults()
	t := time.NewTicker(r.Interval)
	defer t.Stop()
	stats := time.NewTicker(10 * time.Second)
	defer stats.Stop()
	hk := time.NewTicker(10 * time.Minute)
	defer hk.Stop()
	var retryAt time.Time
	var backoff time.Duration
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-stats.C:
			r.Stats(ctx)
		case <-hk.C:
			r.Housekeep(ctx)
		case <-t.C:
			if time.Now().Before(retryAt) {
				continue
			}
			failed := false
			for {
				n, err := r.FlushOnce(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return nil
					}
					failed = true
					r.Log.Warn("outbox publish failed; backing off", "err", err, "backoff", backoff)
					break
				}
				if n < r.Batch {
					break
				}
			}
			if _, err := r.PublishDeadLetters(ctx); err != nil && ctx.Err() == nil {
				failed = true
				r.Log.Warn("DLQ topic publish failed; will retry", "err", err)
			}
			if failed {
				if backoff == 0 {
					backoff = 500 * time.Millisecond
				} else if backoff < 15*time.Second {
					backoff *= 2
				}
				retryAt = time.Now().Add(backoff)
			} else {
				backoff = 0
			}
		}
	}
}
