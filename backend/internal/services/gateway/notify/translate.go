package notify

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/outbox"
)

// Note is one WebSocket notification. Topic prefixes drive the frontend's query invalidation
// (application. task. review. sync. orchestrator. processing.) and must stay stable; payloads carry ids only.
type Note struct {
	Topic   string
	Payload map[string]any
}

// Translate maps a domain event to zero or more notifications. Events that do not concern the UI map to nil.
// Payloads carry ids only (the client refetches through GraphQL).
func Translate(p proto.Message) []Note {
	switch e := p.(type) {
	case *eventsv1.SyncStateChanged:
		topic := "sync.progress"
		switch e.Status {
		case "completed":
			topic = "sync.completed"
		case "failed":
			topic = "sync.failed"
		case "running":
			topic = "sync.started"
		}
		return []Note{{topic, map[string]any{"instance_id": e.InstanceId, "execution_id": e.ExecutionId, "status": e.Status}}}
	case *eventsv1.SyncFailed:
		return []Note{
			{"sync.failed", map[string]any{"instance_id": e.InstanceId, "execution_id": e.ExecutionId, "error": e.Reason, "reauth": e.ReauthRequired}},
			{"orchestrator.updated", map[string]any{"id": e.InstanceId, "instance_id": e.InstanceId}},
		}
	case *eventsv1.SyncListingProgress:
		return []Note{{"sync.progress", map[string]any{"instance_id": e.InstanceId, "execution_id": e.ExecutionId}}}
	case *eventsv1.InstanceChanged:
		return []Note{{"orchestrator.updated", map[string]any{"id": e.InstanceId, "instance_id": e.InstanceId, "status": e.Status}}}
	case *eventsv1.AccountStatusChanged:
		return []Note{{"orchestrator.updated", map[string]any{"account_id": e.AccountId, "status": e.Status}}}
	case *eventsv1.AccountDisconnected:
		return []Note{{"orchestrator.updated", map[string]any{"account_id": e.AccountId}}}
	case *eventsv1.ApplicationChanged:
		change := e.Change
		switch change {
		case "created", "updated", "status_changed", "event_recorded", "deleted":
		default:
			change = "updated"
		}
		return []Note{{"application." + change, map[string]any{"id": e.ApplicationId, "application_id": e.ApplicationId, "version": e.Version}}}
	case *eventsv1.ApplicationTaskChanged:
		return []Note{{"task.updated", map[string]any{"application_id": e.ApplicationId, "task_id": e.TaskId}}}
	case *eventsv1.ReviewQueueChanged:
		change := e.Change
		if change != "resolved" {
			change = "created"
		}
		return []Note{{"review." + change, map[string]any{"review_item_id": e.ReviewItemId}}}
	case *eventsv1.EmailProcessingCompleted:
		return []Note{{"processing.progress", map[string]any{"instance_id": e.InstanceId, "execution_id": e.ExecutionId,
			"outcome": e.Outcome, "application_id": e.ApplicationId}}}
	}
	return nil
}

// TranslateEnvelope is Translate plus the orchestrator context carried on the envelope.
func TranslateEnvelope(env *eventsv1.Envelope) []Note {
	notes := Translate(events.Payload(env))
	if env.OrchestratorInstanceId != "" {
		for _, n := range notes {
			if _, ok := n.Payload["instance_id"]; !ok {
				n.Payload["instance_id"] = env.OrchestratorInstanceId
			}
		}
	}
	return notes
}

// Store persists notifications for consumed events.
type Store struct{ Pool *pgxpool.Pool }

const consumerName = "gateway"

// Apply handles one consumed envelope idempotently: the inbox row and the notifications are written in one
// transaction, so a redelivered event never produces duplicate notifications.
func (s *Store) Apply(ctx context.Context, env *eventsv1.Envelope) error {
	notes := TranslateEnvelope(env)
	if len(notes) == 0 {
		return nil
	}
	uid, err := uuid.Parse(env.UserId)
	if err != nil {
		return nil // not addressed to a user (system event)
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, consumerName, env.EventId)
	if err != nil {
		return fmt.Errorf("inbox: %w", err)
	}
	if !first {
		return nil
	}
	for _, n := range notes {
		b, _ := json.Marshal(n.Payload)
		// only for users that still exist (events can race a data deletion)
		if _, err := tx.Exec(ctx, `INSERT INTO notifications(user_id, topic, payload)
			SELECT $1,$2,$3 WHERE EXISTS (SELECT 1 FROM users WHERE id=$1)`, uid, n.Topic, b); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
