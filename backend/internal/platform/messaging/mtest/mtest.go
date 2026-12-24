// Package mtest gives platform tests a migrated schema that has the same outbox/inbox/messaging tables every service has.
package mtest

import (
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5/pgxpool"

	"orchhub/internal/platform/messaging"
	"orchhub/internal/platform/pgtest"
)

const base = `
CREATE TABLE outbox (id bigserial PRIMARY KEY, topic text NOT NULL, key text NOT NULL, event_id uuid NOT NULL UNIQUE, payload bytea NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz);
CREATE INDEX outbox_unpublished ON outbox(id) WHERE published_at IS NULL;
CREATE TABLE inbox (consumer text NOT NULL, event_id uuid NOT NULL, received_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (consumer, event_id));
`

// Pool returns a fresh schema with outbox, inbox, consumer_retries, dead_letters and dead_letter_replays.
func Pool(t testing.TB) *pgxpool.Pool {
	fs := fstest.MapFS{
		"m/001_base.sql":      {Data: []byte(base)},
		"m/010_messaging.sql": {Data: []byte(messaging.SQL)},
	}
	return pgtest.Pool(t, fs, "m")
}
