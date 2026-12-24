-- Messaging reliability tables shared by every service (applied identically by each service's own migrations as
-- 010_messaging.sql, inside that service's schema). Additive and idempotent: never drops or rewrites data.
-- The canonical copy is backend/internal/platform/messaging/messaging.sql; a test keeps all copies identical.

-- Outbox: lease-based claiming (rows are claimed under a lease, published OUTSIDE any transaction, then acknowledged).
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS attempts         int  NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS locked_by        text;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS last_error       text;
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS dead_at          timestamptz; -- unpublishable (e.g. record too large): skipped, alerted
CREATE INDEX IF NOT EXISTS outbox_unpublished_key ON outbox(key, id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS outbox_published_idx   ON outbox(published_at) WHERE published_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS inbox_received_idx     ON inbox(received_at);

-- Durable retry state of consumed events (replaces in-memory retry counters).
CREATE TABLE IF NOT EXISTS consumer_retries (
  consumer        text        NOT NULL,
  event_id        uuid        NOT NULL,
  attempts        int         NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  first_failed_at timestamptz NOT NULL DEFAULT now(),
  last_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS consumer_retries_age_idx ON consumer_retries(last_attempt_at);

-- Dead letters: events a consumer gave up on. The row is the durable record; published_at tracks the copy on the Kafka
-- DLQ topic (published asynchronously by the outbox relay, so a broker outage can never lose a parked event).
CREATE TABLE IF NOT EXISTS dead_letters (
  id           bigserial   PRIMARY KEY,
  consumer     text        NOT NULL,
  event_id     uuid,
  topic        text        NOT NULL,
  partition    int         NOT NULL,
  "offset"     bigint      NOT NULL,
  user_id      text        NOT NULL DEFAULT '',
  event_type   text        NOT NULL DEFAULT '',
  kind         text        NOT NULL CHECK (kind IN ('permanent','exhausted','undecodable')),
  error        text        NOT NULL DEFAULT '',
  attempts     int         NOT NULL DEFAULT 0,
  payload      bytea       NOT NULL,
  status       text        NOT NULL DEFAULT 'new' CHECK (status IN ('new','replayed','discarded')),
  replay_of    bigint,
  settled_at   timestamptz,           -- domain settlement hook completed (e.g. execution told the message failed)
  published_at timestamptz,           -- copy published on the DLQ topic
  replayed_at  timestamptz,
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  UNIQUE (consumer, topic, partition, "offset")
);
CREATE INDEX IF NOT EXISTS dead_letters_status_idx ON dead_letters(status, created_at);
CREATE INDEX IF NOT EXISTS dead_letters_unpublished_idx ON dead_letters(id) WHERE published_at IS NULL;

-- Audit trail of replay / discard actions.
CREATE TABLE IF NOT EXISTS dead_letter_replays (
  id             bigserial   PRIMARY KEY,
  dead_letter_id bigint      NOT NULL REFERENCES dead_letters(id) ON DELETE CASCADE,
  action         text        NOT NULL CHECK (action IN ('replay','discard')),
  replay_id      text        NOT NULL UNIQUE,
  target         text        NOT NULL DEFAULT '',
  actor          text        NOT NULL DEFAULT '',
  result         text        NOT NULL DEFAULT 'published',
  error          text        NOT NULL DEFAULT '',
  created_at     timestamptz NOT NULL DEFAULT now()
);
