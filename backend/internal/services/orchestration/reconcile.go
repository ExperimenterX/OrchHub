package orchestration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/metrics"
)

// Recovery sources of truth are PostgreSQL rows (executions + the integration service's references), never the broker.
// An execution is "unsettled" while it is queued/running and (listing is not done OR processed+failed < enqueued).
// After a grace period without progress the orchestrator asks the owning services to re-drive ONLY that work:
//
//	queued, nothing seen yet      -> re-publish SyncRequested (the integration service treats an existing run as a resume)
//	otherwise                     -> SyncControlRequested{action: reconcile}      re-announce listing progress + re-emit unsettled messages
//	still unsettled after retries -> SyncControlRequested{action: reconcile_all}  also re-emit messages the integration service believes settled
//
// The AI Service answers a re-emitted EmailDiscovered for an already settled message by re-announcing its recorded outcome,
// and settlement is idempotent (execution_messages), so a re-drive never double counts and never re-runs the model.

const (
	// ReconcileDefaultGrace is how long an execution may be silent before it is re-driven.
	ReconcileDefaultGrace = 2 * time.Minute
	// MaxReconciles bounds the re-drives of one execution; afterwards the stall watchdog decides.
	MaxReconciles = 6
)

// Reconcile re-drives unsettled executions that were silent for `grace`. It returns the number re-driven.
func (s *Service) Reconcile(ctx context.Context, grace time.Duration) (int, error) {
	return s.reconcile(ctx, grace, uuid.Nil)
}

func (s *Service) reconcile(ctx context.Context, grace time.Duration, only uuid.UUID) (int, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	g := fmt.Sprintf("%d seconds", int(grace.Seconds()))
	rows, err := tx.Query(ctx, `SELECT id, user_id, instance_id, status, discovered, listing_done, reconcile_count FROM executions
		WHERE status IN ('queued','running') AND ($3::uuid IS NULL OR id=$3)
		  AND (processed+failed < enqueued OR NOT listing_done)
		  AND ($3::uuid IS NOT NULL OR (COALESCE(last_progress_at, created_at) < now() - $1::interval
		       AND (last_reconcile_at IS NULL OR last_reconcile_at < now() - $1::interval) AND reconcile_count < $2))
		ORDER BY COALESCE(last_progress_at, created_at) LIMIT 50 FOR UPDATE SKIP LOCKED`, g, MaxReconciles, nilIfZero(only))
	if err != nil {
		return 0, err
	}
	type ex struct {
		id, user, inst uuid.UUID
		status         string
		discovered     int
		listingDone    bool
		count          int
	}
	var xs []ex
	for rows.Next() {
		var x ex
		if err := rows.Scan(&x.id, &x.user, &x.inst, &x.status, &x.discovered, &x.listingDone, &x.count); err != nil {
			rows.Close()
			return 0, err
		}
		xs = append(xs, x)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, x := range xs {
		switch {
		case x.status == "queued" && x.discovered == 0:
			if err := s.emitSyncRequested(ctx, tx, x.id); err != nil {
				slog.Warn("reconcile: cannot re-publish SyncRequested", "execution", x.id, "err", err)
				continue
			}
		default:
			action := "reconcile"
			if x.count >= 2 {
				action = "reconcile_all"
			}
			if err := s.emit(ctx, tx, x.user, "", events.Scope{InstanceID: x.inst.String(), ExecutionID: x.id.String()},
				&eventsv1.SyncControlRequested{ExecutionId: x.id.String(), InstanceId: x.inst.String(), Action: action}); err != nil {
				return 0, err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE executions SET reconcile_count=reconcile_count+1, last_reconcile_at=now() WHERE id=$1`, x.id); err != nil {
			return 0, err
		}
		metrics.Default.Inc("orchhub_reconcile_redrives_total", "service", Name)
		slog.Info("reconcile: re-driving unsettled execution", "execution", x.id, "status", x.status, "attempt", x.count+1)
	}
	return len(xs), tx.Commit(ctx)
}

func nilIfZero(id uuid.UUID) any {
	if id == uuid.Nil {
		return nil
	}
	return id
}

// InfraCheck reports whether a dependency that executions need in order to make progress is available.
type InfraCheck struct {
	Name  string
	Check func(ctx context.Context) error
}

// InfraHealthy runs the checks; the first failing one is returned.
func (s *Service) InfraHealthy(ctx context.Context) (string, error) {
	for _, c := range s.Infra {
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := c.Check(cctx)
		cancel()
		if err != nil {
			metrics.Default.Set("orchhub_infra_unhealthy", 1, "component", c.Name)
			return c.Name, err
		}
		metrics.Default.Set("orchhub_infra_unhealthy", 0, "component", c.Name)
	}
	return "", nil
}

// PauseStallClock stops the stall watchdog for active executions while infrastructure (broker, peer services, own
// outbox) is unavailable: no progress is possible then, and a temporary outage must not permanently fail work. It
// returns the number of executions whose clock was held.
func (s *Service) PauseStallClock(ctx context.Context) (int64, error) {
	tag, err := s.Pool.Exec(ctx, `UPDATE executions SET last_progress_at=now() WHERE status IN ('queued','running')`)
	return tag.RowsAffected(), err
}

// Tick is the per-minute maintenance pass: infrastructure check -> (stall-clock hold | reconcile + watchdog) -> housekeeping.
func (s *Service) Tick(ctx context.Context, log *slog.Logger, stall, grace time.Duration) {
	if name, err := s.InfraHealthy(ctx); err != nil {
		n, _ := s.PauseStallClock(ctx)
		log.Warn("infrastructure unavailable: stall clock held, no executions are failed", "component", name, "err", err.Error(), "executions", n)
		return
	}
	if err := s.DetectTopicReset(ctx, log); err != nil {
		log.Warn("topic reset detection", "err", err)
	}
	if n, err := s.Reconcile(ctx, grace); err != nil {
		log.Error("reconcile", "err", err)
	} else if n > 0 {
		log.Warn("re-drove unsettled executions", "count", n)
	}
	if n, err := s.FailStalled(ctx, stall); err != nil {
		log.Error("watchdog", "err", err)
	} else if n > 0 {
		log.Warn("failed stalled executions", "count", n)
	}
}

// TopicIDs returns the broker's current topic ids (they change when a topic is recreated, e.g. after the Kafka volume was lost).
type TopicIDs func(ctx context.Context) (map[string]string, error)

// DetectTopicReset notices that Kafka topics were recreated since the last look (permanent broker data loss). Events that
// were published but not yet consumed are gone, so every unsettled execution is re-driven immediately from PostgreSQL.
func (s *Service) DetectTopicReset(ctx context.Context, log *slog.Logger) error {
	if s.TopicIDs == nil {
		return nil
	}
	cur, err := s.TopicIDs(ctx)
	if err != nil {
		return err
	}
	changed := false
	for topic, id := range cur {
		var old string
		err := s.Pool.QueryRow(ctx, `SELECT value FROM infra_state WHERE key=$1`, "topic_id:"+topic).Scan(&old)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if old != "" && old != id {
			changed = true
			log.Error("Kafka topic was recreated (broker data loss): re-driving unsettled work from PostgreSQL", "topic", topic)
		}
		if old != id {
			if _, err := s.Pool.Exec(ctx, `INSERT INTO infra_state(key,value) VALUES($1,$2) ON CONFLICT (key) DO UPDATE SET value=$2, updated_at=now()`, "topic_id:"+topic, id); err != nil {
				return err
			}
		}
	}
	if !changed {
		return nil
	}
	metrics.Default.Inc("orchhub_kafka_topic_resets_total")
	if _, err := s.Pool.Exec(ctx, `UPDATE executions SET reconcile_count=0, last_reconcile_at=NULL WHERE status IN ('queued','running')`); err != nil {
		return err
	}
	n, err := s.reconcile(ctx, 0, uuid.Nil) // grace ignored by resetting the filters above: eligible immediately
	if err != nil {
		return err
	}
	log.Warn("re-drove executions after topic reset", "count", n)
	return nil
}

// Housekeep prunes settlement rows of long finished executions. execution_messages is the de-duplication ledger for
// EmailProcessing* events, so rows are only removed once their execution finished AND the retention window (longer
// than the topic retention, see RETENTION settings) has passed, i.e. when no such event can be re-delivered any more.
func (s *Service) Housekeep(ctx context.Context, keep time.Duration) {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM execution_messages WHERE execution_id IN (
		SELECT id FROM executions WHERE status IN ('completed','failed','cancelled') AND finished_at < now() - $1::interval LIMIT 500)`,
		fmt.Sprintf("%d seconds", int(keep.Seconds())))
	if err != nil {
		slog.Warn("housekeeping execution_messages", "err", err)
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		slog.Info("housekeeping pruned rows", "table", "execution_messages", "rows", n)
	}
}
