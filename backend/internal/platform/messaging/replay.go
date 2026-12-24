package messaging

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"orchhub/internal/platform/kafkax"
)

// Letter is a dead letter as shown to operators.
type Letter struct {
	ID        int64
	Consumer  string
	Topic     string
	Partition int32
	Offset    int64
	EventID   string
	UserID    string
	Type      string
	Kind      string
	Error     string
	Attempts  int
	Status    string
	Settled   bool
	Published bool
	CreatedAt time.Time
}

// Replayer inspects and replays dead letters of ONE service (its own schema). A replay re-publishes the original
// envelope - same event id - to the original topic, addressed to exactly the consumer group that gave up on it
// (header target-consumer): every other group acknowledges and ignores it. Because the event id is unchanged, the
// consumer's inbox / idempotency keys make an already-completed effect a no-op. Every action is audited in
// dead_letter_replays.
type Replayer struct {
	Pool     *pgxpool.Pool
	Producer kafkax.Publisher
}

var ErrNotReplayable = errors.New("dead letter is not replayable")

func (r *Replayer) List(ctx context.Context, status, consumer string, limit int) ([]Letter, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := r.Pool.Query(ctx, `SELECT id, consumer, topic, partition, "offset", COALESCE(event_id::text,''), user_id, event_type, kind, error, attempts,
		status, settled_at IS NOT NULL, published_at IS NOT NULL, created_at FROM dead_letters
		WHERE ($1='' OR status=$1) AND ($2='' OR consumer=$2) ORDER BY id DESC LIMIT $3`, status, consumer, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Letter
	for rows.Next() {
		var l Letter
		if err := rows.Scan(&l.ID, &l.Consumer, &l.Topic, &l.Partition, &l.Offset, &l.EventID, &l.UserID, &l.Type, &l.Kind, &l.Error, &l.Attempts,
			&l.Status, &l.Settled, &l.Published, &l.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// Replay re-publishes one dead letter. A letter that was already replayed needs force=true (and is still
// de-duplicated by the consumer's inbox / idempotency keys).
func (r *Replayer) Replay(ctx context.Context, id int64, actor string, force bool) (replayID string, err error) {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	var consumer, topic, userID, kind, status string
	var payload []byte
	err = tx.QueryRow(ctx, `SELECT consumer, topic, user_id, kind, status, payload FROM dead_letters WHERE id=$1 FOR UPDATE`, id).
		Scan(&consumer, &topic, &userID, &kind, &status, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("dead letter %d not found", id)
	}
	if err != nil {
		return "", err
	}
	switch {
	case kind == "undecodable":
		return "", fmt.Errorf("%w: undecodable payloads cannot be replayed (discard it)", ErrNotReplayable)
	case status == "discarded":
		return "", fmt.Errorf("%w: it was discarded", ErrNotReplayable)
	case status == "replayed" && !force:
		return "", fmt.Errorf("%w: already replayed (use force to repeat; completed effects stay de-duplicated)", ErrNotReplayable)
	}
	replayID = uuid.NewString()
	if _, err := tx.Exec(ctx, `UPDATE dead_letters SET status='replayed', replayed_at=now(), updated_at=now() WHERE id=$1`, id); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO dead_letter_replays(dead_letter_id,action,replay_id,target,actor,result) VALUES($1,'replay',$2,$3,$4,'pending')`,
		id, replayID, consumer, actor); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	errs := r.Producer.PublishBatch(ctx, []kafkax.Msg{{Topic: topic, Key: userID, Value: payload, Headers: map[string]string{
		kafkax.HeaderTarget: consumer, kafkax.HeaderReplayID: replayID, "replay-of": strconv.FormatInt(id, 10)}}})
	ctx = context.WithoutCancel(ctx)
	if errs[0] != nil {
		r.Pool.Exec(ctx, `UPDATE dead_letter_replays SET result='failed', error=$2 WHERE replay_id=$1`, replayID, errs[0].Error())
		r.Pool.Exec(ctx, `UPDATE dead_letters SET status=$2, updated_at=now() WHERE id=$1`, id, status)
		return replayID, fmt.Errorf("publish replay: %w", errs[0])
	}
	_, err = r.Pool.Exec(ctx, `UPDATE dead_letter_replays SET result='published' WHERE replay_id=$1`, replayID)
	return replayID, err
}

// Discard marks a dead letter as intentionally dropped (audited). It is only deleted by housekeeping long afterwards.
func (r *Replayer) Discard(ctx context.Context, id int64, actor, reason string) error {
	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE dead_letters SET status='discarded', updated_at=now() WHERE id=$1 AND status<>'discarded'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("dead letter %d not found or already discarded", id)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO dead_letter_replays(dead_letter_id,action,replay_id,actor,result,error) VALUES($1,'discard',$2,$3,'discarded',$4)`,
		id, uuid.NewString(), actor, reason); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
