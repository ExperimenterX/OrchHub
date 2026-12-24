// Package notify turns domain events (Kafka) into per-user realtime notifications. Notifications are
// persisted in the gateway's `notifications` table (replay log) and fanned out to WebSocket connections
// by an in-process hub that polls the table, which keeps it correct with several gateway replicas.
package notify

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	ID      int64           `json:"id"`
	Topic   string          `json:"topic"`
	Payload json.RawMessage `json:"payload"`
}

type Hub struct {
	pool *pgxpool.Pool
	mu   sync.RWMutex
	subs map[uuid.UUID]map[chan Event]struct{}
}

func NewHub(pool *pgxpool.Pool) *Hub {
	return &Hub{pool: pool, subs: map[uuid.UUID]map[chan Event]struct{}{}}
}

func (h *Hub) Subscribe(u uuid.UUID) (chan Event, func()) {
	ch := make(chan Event, 64)
	h.mu.Lock()
	if h.subs[u] == nil {
		h.subs[u] = map[chan Event]struct{}{}
	}
	h.subs[u][ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subs[u], ch)
		if len(h.subs[u]) == 0 {
			delete(h.subs, u)
		}
		h.mu.Unlock()
	}
}

// Since returns events for the user after id (replay for missed events). truncated=true means the
// client should do a full refetch.
func (h *Hub) Since(ctx context.Context, u uuid.UUID, id int64) (evs []Event, truncated bool, err error) {
	rows, err := h.pool.Query(ctx, `SELECT id, topic, payload FROM notifications WHERE user_id=$1 AND id>$2 ORDER BY id LIMIT 501`, u, id)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.Topic, &e.Payload); err != nil {
			return nil, false, err
		}
		evs = append(evs, e)
	}
	if len(evs) > 500 {
		return evs[:500], true, nil
	}
	return evs, false, nil
}

// MaxID returns the latest notification id for a user (0 if none).
func (h *Hub) MaxID(ctx context.Context, u uuid.UUID) int64 {
	var id int64
	h.pool.QueryRow(ctx, `SELECT COALESCE(MAX(id),0) FROM notifications WHERE user_id=$1`, u).Scan(&id)
	return id
}

// Publish stores a notification directly (used by tests and local producers).
func (h *Hub) Publish(ctx context.Context, u uuid.UUID, topic string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = h.pool.Exec(ctx, `INSERT INTO notifications(user_id, topic, payload) VALUES($1,$2,$3)`, u, topic, b)
	return err
}

// Run polls the notifications table and dispatches new rows to subscribers.
func (h *Hub) Run(ctx context.Context) error {
	var last int64
	h.pool.QueryRow(ctx, `SELECT COALESCE(MAX(id),0) FROM notifications`).Scan(&last)
	t := time.NewTicker(300 * time.Millisecond)
	defer t.Stop()
	purge := time.NewTicker(time.Hour)
	defer purge.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-purge.C:
			h.pool.Exec(ctx, `DELETE FROM notifications WHERE created_at < now() - interval '7 days'`)
		case <-t.C:
			rows, err := h.pool.Query(ctx, `SELECT id, user_id, topic, payload FROM notifications WHERE id>$1 ORDER BY id LIMIT 1000`, last)
			if err != nil {
				slog.Error("notifications poll", "err", err)
				continue
			}
			type item struct {
				u uuid.UUID
				e Event
			}
			var items []item
			for rows.Next() {
				var it item
				if err := rows.Scan(&it.e.ID, &it.u, &it.e.Topic, &it.e.Payload); err == nil {
					items = append(items, it)
				}
			}
			rows.Close()
			for _, it := range items {
				last = it.e.ID
				h.mu.RLock()
				for ch := range h.subs[it.u] {
					select {
					case ch <- it.e:
					default: // slow consumer: it recovers via replay on reconnect
					}
				}
				h.mu.RUnlock()
			}
		}
	}
}
