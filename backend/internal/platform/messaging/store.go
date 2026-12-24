// Package messaging holds the PostgreSQL-backed reliability state every service shares: durable consumer retries,
// dead letters (+ DLQ topic publication), the replay ledger and safe housekeeping. The tables live in each service's own
// schema (messaging.sql, applied as migration 010_messaging.sql), so there is still no cross-service data access.
package messaging

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"orchhub/internal/platform/kafkax"
)

// SQL is the canonical DDL; each service ships an identical copy as migrations/010_messaging.sql.
//
//go:embed messaging.sql
var SQL string

// PGStore implements kafkax.Store on a service's own pool.
type PGStore struct{ Pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *PGStore { return &PGStore{Pool: pool} }

var _ kafkax.Store = (*PGStore)(nil)

func eventUUID(id string) (uuid.UUID, error) { return uuid.Parse(id) }

func (s *PGStore) RetryState(ctx context.Context, consumer, eventID string) (kafkax.RetryState, error) {
	id, err := eventUUID(eventID)
	if err != nil {
		return kafkax.RetryState{}, nil // not a uuid: cannot be tracked, treat as first attempt
	}
	var st kafkax.RetryState
	err = s.Pool.QueryRow(ctx, `SELECT attempts, next_attempt_at FROM consumer_retries WHERE consumer=$1 AND event_id=$2`, consumer, id).
		Scan(&st.Attempts, &st.NextAttemptAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return kafkax.RetryState{}, nil
	}
	return st, err
}

func (s *PGStore) RecordFailure(ctx context.Context, consumer, eventID, errMsg string, next time.Time) (int, error) {
	id, err := eventUUID(eventID)
	if err != nil {
		return 1, nil
	}
	var n int
	err = s.Pool.QueryRow(ctx, `INSERT INTO consumer_retries(consumer,event_id,attempts,next_attempt_at,last_error)
		VALUES($1,$2,1,$3,$4)
		ON CONFLICT (consumer,event_id) DO UPDATE SET attempts=consumer_retries.attempts+1, next_attempt_at=$3, last_error=$4, last_attempt_at=now()
		RETURNING attempts`, consumer, id, next, errMsg).Scan(&n)
	return n, err
}

func (s *PGStore) ClearRetry(ctx context.Context, consumer, eventID string) error {
	id, err := eventUUID(eventID)
	if err != nil {
		return nil
	}
	_, err = s.Pool.Exec(ctx, `DELETE FROM consumer_retries WHERE consumer=$1 AND event_id=$2`, consumer, id)
	return err
}

func (s *PGStore) Park(ctx context.Context, d kafkax.DeadLetter) (int64, error) {
	var ev any
	if d.EventID != "" {
		if u, err := uuid.Parse(d.EventID); err == nil {
			ev = u
		}
	}
	var replayOf any
	if d.ReplayOf > 0 {
		replayOf = d.ReplayOf
	}
	var id int64
	err := s.Pool.QueryRow(ctx, `INSERT INTO dead_letters(consumer,event_id,topic,partition,"offset",user_id,event_type,kind,error,attempts,payload,replay_of)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (consumer,topic,partition,"offset") DO UPDATE SET updated_at=now() RETURNING id`,
		d.Consumer, ev, d.Topic, d.Partition, d.Offset, d.UserID, d.Type, d.Kind, d.Error, d.Attempts, d.Payload, replayOf).Scan(&id)
	return id, err
}

func (s *PGStore) MarkSettled(ctx context.Context, id int64) error {
	_, err := s.Pool.Exec(ctx, `UPDATE dead_letters SET settled_at=now(), updated_at=now() WHERE id=$1`, id)
	return err
}

// String describes the store for logs.
func (s *PGStore) String() string { return fmt.Sprintf("pgstore(%p)", s.Pool) }
