package application

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/outbox"
)

// Topics this service consumes. Application data is NEVER created from events: the only inputs are lifecycle
// events that require deleting data (single write path = gRPC).
var consumedTopics = []string{events.TopicEmail, events.TopicGateway}

// Handlers reacts to deletion events. Each runs in ONE transaction that also records the event in the inbox, so
// duplicate deliveries are no-ops and the deletion + emitted events are atomic.
type Handlers struct {
	Pool *pgxpool.Pool
	Log  *slog.Logger
}

// Handle is a kafkax.Handler. Events that are not for this service are ignored.
func (h *Handlers) Handle(ctx context.Context, env *eventsv1.Envelope) error {
	user, uerr := uuid.Parse(env.UserId)
	switch p := events.Payload(env).(type) {
	case *eventsv1.AccountDisconnected:
		if !p.DeleteData {
			return nil
		}
		if uerr != nil {
			return kafkax.Permanent(uerr)
		}
		acc, err := uuid.Parse(p.AccountId)
		if err != nil {
			return kafkax.Permanent(err)
		}
		return h.once(ctx, env, func(tx pgx.Tx) error { return DeleteData(ctx, tx, user, &acc) })
	case *eventsv1.UserDataDeletionRequested:
		if uerr != nil {
			return kafkax.Permanent(uerr)
		}
		return h.once(ctx, env, func(tx pgx.Tx) error { return DeleteData(ctx, tx, user, nil) })
	}
	return nil
}

func (h *Handlers) once(ctx context.Context, env *eventsv1.Envelope, fn func(tx pgx.Tx) error) error {
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	first, err := outbox.Once(ctx, tx, consumerName, env.EventId)
	if err != nil {
		return err
	}
	if !first {
		return nil
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
