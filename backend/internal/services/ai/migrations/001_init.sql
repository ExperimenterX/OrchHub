-- AI service schema (owned by role svc_ai). Other services' ids are plain values, never foreign keys.
CREATE TABLE ai_extractions (
  id          uuid PRIMARY KEY,
  user_id     text NOT NULL,
  sync_job_id text NOT NULL DEFAULT '',
  account_id  text NOT NULL,
  message_id  text NOT NULL,
  model       text NOT NULL,
  result      jsonb NOT NULL,          -- validated structure only, never email content
  confidence  real NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ai_extractions_msg_idx ON ai_extractions(account_id, message_id, created_at);
CREATE INDEX ai_extractions_user_idx ON ai_extractions(user_id);

CREATE TABLE outbox (
  id           bigserial PRIMARY KEY,
  topic        text NOT NULL,
  key          text NOT NULL,
  event_id     uuid NOT NULL UNIQUE,
  payload      bytea NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
CREATE INDEX outbox_unpublished ON outbox(id) WHERE published_at IS NULL;

CREATE TABLE inbox (
  consumer    text NOT NULL,
  event_id    uuid NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
