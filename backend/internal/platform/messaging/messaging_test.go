package messaging_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/messaging/mtest"
)

// Every service ships an identical copy of the canonical DDL as 010_messaging.sql.
func TestServiceMigrationsMatchCanonicalDDL(t *testing.T) {
	files, err := filepath.Glob("../../services/*/migrations/010_messaging.sql")
	if err != nil || len(files) != 5 {
		t.Fatalf("found %d service copies (%v), want 5", len(files), err)
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != messaging.SQL {
			t.Errorf("%s differs from platform/messaging/messaging.sql", f)
		}
	}
}

type pub struct {
	sent []kafkax.Msg
	err  error
}

func (p *pub) PublishBatch(_ context.Context, m []kafkax.Msg) []error {
	if p.err != nil {
		return []error{p.err}
	}
	p.sent = append(p.sent, m...)
	return make([]error, len(m))
}

func TestReplayIsTargetedAuditedAndNotRepeatedBlindly(t *testing.T) {
	ctx := context.Background()
	pool := mtest.Pool(t)
	store := messaging.NewStore(pool)
	id, err := store.Park(ctx, kafkax.DeadLetter{Consumer: "ai", Topic: "orchhub.integrations.v1", Partition: 1, Offset: 9, EventID: uuid.NewString(),
		UserID: "u1", Type: "EmailDiscovered", Kind: "exhausted", Error: "llm down", Attempts: 6, Payload: []byte("envelope-bytes")})
	if err != nil {
		t.Fatal(err)
	}
	p := &pub{}
	r := &messaging.Replayer{Pool: pool, Producer: p}
	rid, err := r.Replay(ctx, id, "ops", false)
	if err != nil {
		t.Fatal(err)
	}
	m := p.sent[0]
	if m.Topic != "orchhub.integrations.v1" || m.Key != "u1" || string(m.Value) != "envelope-bytes" ||
		m.Headers[kafkax.HeaderTarget] != "ai" || m.Headers[kafkax.HeaderReplayID] != rid || m.Headers["replay-of"] == "" {
		t.Fatalf("replay record is not targeted: %+v", m)
	}
	var status, result, actor string
	pool.QueryRow(ctx, `SELECT status FROM dead_letters WHERE id=$1`, id).Scan(&status)
	pool.QueryRow(ctx, `SELECT result, actor FROM dead_letter_replays WHERE replay_id=$1`, rid).Scan(&result, &actor)
	if status != "replayed" || result != "published" || actor != "ops" {
		t.Fatalf("status=%s result=%s actor=%s", status, result, actor)
	}
	// duplicate protection: a second replay needs force
	if _, err := r.Replay(ctx, id, "ops", false); !errors.Is(err, messaging.ErrNotReplayable) {
		t.Fatalf("second replay without force: %v", err)
	}
	if len(p.sent) != 1 {
		t.Fatal("blind second replay published")
	}
	if _, err := r.Replay(ctx, id, "ops", true); err != nil || len(p.sent) != 2 {
		t.Fatalf("forced replay: %v", err)
	}
	// failed publish restores the status so it can be retried, and is audited as failed
	id2, _ := store.Park(ctx, kafkax.DeadLetter{Consumer: "ai", Topic: "t", Offset: 10, EventID: uuid.NewString(), Kind: "permanent", Payload: []byte("x")})
	p.err = errors.New("broker down")
	rid2, err := r.Replay(ctx, id2, "ops", false)
	if err == nil {
		t.Fatal("want publish error")
	}
	pool.QueryRow(ctx, `SELECT status FROM dead_letters WHERE id=$1`, id2).Scan(&status)
	pool.QueryRow(ctx, `SELECT result FROM dead_letter_replays WHERE replay_id=$1`, rid2).Scan(&result)
	if status != "new" || result != "failed" {
		t.Fatalf("after failed publish: status=%s result=%s", status, result)
	}
	// undecodable and discarded letters are not replayable
	id3, _ := store.Park(ctx, kafkax.DeadLetter{Consumer: "ai", Topic: "t", Offset: 11, Kind: "undecodable", Payload: []byte("\xff")})
	if _, err := r.Replay(ctx, id3, "ops", false); !errors.Is(err, messaging.ErrNotReplayable) {
		t.Fatalf("undecodable replay: %v", err)
	}
	if err := r.Discard(ctx, id3, "ops", "garbage"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Replay(ctx, id3, "ops", true); !errors.Is(err, messaging.ErrNotReplayable) {
		t.Fatalf("discarded replay: %v", err)
	}
	ls, err := r.List(ctx, "replayed", "", 10)
	if err != nil || len(ls) != 1 || ls[0].ID != id {
		t.Fatalf("list: %v %+v", err, ls)
	}
}
