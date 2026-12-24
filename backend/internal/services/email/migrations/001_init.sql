-- Email Integration Service schema (`integrations`, owner: svc_email).
-- No foreign keys to other services' tables: user ids / instance ids are plain uuids kept consistent through events.
-- Every table carries user_id and every query filters on it (user isolation is enforced in the queries, not by roles).
-- This service stores REFERENCES to mail only (provider message/thread ids). Subjects, snippets and bodies are never
-- persisted here; they are read from Gmail on demand and live in memory for one processing run.

-- Provider accounts (no secrets in this table).
CREATE TABLE connected_accounts (
  id          uuid PRIMARY KEY,
  user_id     uuid NOT NULL,
  provider    text NOT NULL CHECK (provider IN ('gmail')),
  email       text NOT NULL,
  status      text NOT NULL DEFAULT 'active' CHECK (status IN ('active','expired','revoked','disconnected')),
  scopes      text[] NOT NULL DEFAULT '{}',
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, provider, email)
);
CREATE INDEX connected_accounts_user_idx ON connected_accounts(user_id, status);

-- OAuth tokens: AES-GCM ciphertext only (never plaintext). Nothing outside this service can read this table.
CREATE TABLE oauth_credentials (
  account_id   uuid PRIMARY KEY REFERENCES connected_accounts(id) ON DELETE CASCADE,
  user_id      uuid NOT NULL,
  enc_access   bytea,
  enc_refresh  bytea,
  token_expiry timestamptz,
  key_version  int NOT NULL DEFAULT 1,
  updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX oauth_credentials_user_idx ON oauth_credentials(user_id);

-- Short-lived (10 min) handle between "code exchanged" and "account saved" (the gateway resolves the user in between).
CREATE TABLE oauth_grants (
  id           uuid PRIMARY KEY,
  user_id      uuid,                        -- unknown until SaveAccount
  email        text NOT NULL,
  enc_access   bytea,
  enc_refresh  bytea,
  token_expiry timestamptz,
  scopes       text[] NOT NULL DEFAULT '{}',
  expires_at   timestamptz NOT NULL
);
CREATE INDEX oauth_grants_expiry_idx ON oauth_grants(expires_at);

-- Provider cursor (Gmail historyId) per (account, orchestrator instance). Owned here; promoted only when the
-- orchestration reports the execution completed, so an interrupted run is retried from the old cursor.
CREATE TABLE sync_checkpoints (
  id             uuid PRIMARY KEY,
  user_id        uuid NOT NULL,
  account_id     uuid NOT NULL REFERENCES connected_accounts(id) ON DELETE CASCADE,
  instance_id    uuid NOT NULL,
  history_id     text NOT NULL,
  last_synced_at timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (account_id, instance_id)
);
CREATE INDEX sync_checkpoints_user_idx ON sync_checkpoints(user_id);

-- Message references discovered in the mailbox (dedupe + processing status). References only.
-- Listing order: monotonically increasing in the order the provider listed messages (backfills list newest first).
CREATE SEQUENCE email_references_list_seq;

CREATE TABLE email_references (
  id                  uuid PRIMARY KEY,
  user_id             uuid NOT NULL,
  account_id          uuid NOT NULL REFERENCES connected_accounts(id) ON DELETE CASCADE,
  provider_message_id text NOT NULL,
  thread_id           text NOT NULL DEFAULT '',
  internal_date       timestamptz,
  status              text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','processed','irrelevant','failed')),
  error               text,
  run_id              uuid,        -- execution that will emit this reference (deferred, oldest-first emission)
  list_seq            bigint NOT NULL DEFAULT nextval('email_references_list_seq'),
  emitted_at          timestamptz, -- set when EmailDiscovered was emitted for the run_id execution
  processed_at        timestamptz,
  created_at          timestamptz NOT NULL DEFAULT now(),
  updated_at          timestamptz NOT NULL DEFAULT now(),
  UNIQUE (account_id, provider_message_id)
);
CREATE INDEX email_references_user_idx ON email_references(user_id, status);
CREATE INDEX email_references_run_idx ON email_references(run_id, list_seq) WHERE run_id IS NOT NULL;

-- One listing run per orchestration execution; also the resumable checkpoint inside a run.
CREATE TABLE sync_runs (
  execution_id       uuid PRIMARY KEY,
  user_id            uuid NOT NULL,
  account_id         uuid NOT NULL,
  instance_id        uuid NOT NULL,
  correlation_id     text NOT NULL DEFAULT '',
  kind               text NOT NULL CHECK (kind IN ('backfill','baseline','incremental','manual','resync')),
  status             text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','running','paused','completed','cancelled','failed')),
  start_history_id   text,             -- cursor to start an incremental run from (copied from sync_checkpoints)
  page_token         text,             -- resume point for paginated listing
  pending_history_id text,             -- captured before listing; promoted to sync_checkpoints on completion
  since              timestamptz,
  batch_size         int NOT NULL DEFAULT 25,
  listing_complete    boolean NOT NULL DEFAULT false, -- all pages listed; emission of EmailDiscovered may still be pending
  listing_done       boolean NOT NULL DEFAULT false,
  discovered         int NOT NULL DEFAULT 0,
  duplicates         int NOT NULL DEFAULT 0,
  enqueued           int NOT NULL DEFAULT 0,
  provider_errors    int NOT NULL DEFAULT 0,
  attempts           int NOT NULL DEFAULT 0,
  error              text,
  next_run_at        timestamptz NOT NULL DEFAULT now(),
  locked_until       timestamptz,
  created_at         timestamptz NOT NULL DEFAULT now(),
  updated_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX sync_runs_due_idx ON sync_runs(next_run_at) WHERE status IN ('queued','running');
CREATE INDEX sync_runs_user_idx ON sync_runs(user_id);

-- Transactional outbox (events this service produces) and inbox (consumed event ids) - see platform/outbox.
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
