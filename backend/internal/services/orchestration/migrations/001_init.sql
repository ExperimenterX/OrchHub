-- Orchestration service schema. user_id / account_id are plain uuids owned by other services (no cross-schema FKs).

CREATE TABLE orchestrator_definitions (
  id                    text PRIMARY KEY,
  name                  text NOT NULL,
  description           text NOT NULL,
  required_integrations text[] NOT NULL DEFAULT '{}',
  required_permissions  text[] NOT NULL DEFAULT '{}',
  default_config        jsonb NOT NULL DEFAULT '{}'
);

CREATE TABLE orchestrator_instances (
  id               uuid PRIMARY KEY,
  user_id          uuid NOT NULL,
  definition_id    text NOT NULL REFERENCES orchestrator_definitions(id),
  account_id       uuid NOT NULL,
  account_email    text NOT NULL DEFAULT '',       -- denormalised from the email service (events)
  account_status   text NOT NULL DEFAULT 'active',
  status           text NOT NULL DEFAULT 'disabled'
                   CHECK (status IN ('disabled','enabled','paused','needs_reauth')),
  config           jsonb NOT NULL DEFAULT '{}',
  history_id       text,                           -- incremental sync checkpoint (provider cursor)
  last_run_at      timestamptz,
  last_success_at  timestamptz,
  health           text NOT NULL DEFAULT 'unknown' CHECK (health IN ('unknown','healthy','degraded','failing')),
  last_error       text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, definition_id, account_id)
);
CREATE INDEX orch_inst_user_idx ON orchestrator_instances(user_id);
CREATE INDEX orch_inst_status_idx ON orchestrator_instances(status);
CREATE INDEX orch_inst_account_idx ON orchestrator_instances(account_id);

CREATE TABLE sync_jobs (
  id              uuid PRIMARY KEY,
  user_id         uuid NOT NULL,
  instance_id     uuid NOT NULL REFERENCES orchestrator_instances(id) ON DELETE CASCADE,
  kind            text NOT NULL CHECK (kind IN ('initial','incremental','manual','resync')),
  status          text NOT NULL DEFAULT 'queued'
                  CHECK (status IN ('queued','running','paused','completed','failed','cancelled')),
  params          jsonb NOT NULL DEFAULT '{}',
  new_history_id  text,                            -- reported by the email service; committed on completion
  listing_done    boolean NOT NULL DEFAULT false,
  enqueued        int NOT NULL DEFAULT 0,
  discovered      int NOT NULL DEFAULT 0,
  processed       int NOT NULL DEFAULT 0,
  relevant        int NOT NULL DEFAULT 0,
  apps_created    int NOT NULL DEFAULT 0,
  apps_updated    int NOT NULL DEFAULT 0,
  duplicates      int NOT NULL DEFAULT 0,
  failed          int NOT NULL DEFAULT 0,
  llm_failures    int NOT NULL DEFAULT 0,
  provider_errors int NOT NULL DEFAULT 0,
  error           text,
  correlation_id  text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now(),
  started_at      timestamptz,
  finished_at     timestamptz
);
CREATE INDEX sync_jobs_instance_idx ON sync_jobs(instance_id, created_at DESC);
CREATE INDEX sync_jobs_user_idx ON sync_jobs(user_id);
-- at most one active sync per instance
CREATE UNIQUE INDEX sync_jobs_one_active ON sync_jobs(instance_id) WHERE status IN ('queued','running','paused');

-- Each (sync job, message) is counted exactly once no matter how often events are redelivered.
CREATE TABLE sync_job_settled (
  sync_job_id uuid NOT NULL,
  message_id  text NOT NULL,
  outcome     text NOT NULL,
  settled_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (sync_job_id, message_id)
);

CREATE TABLE audit_log (
  id          bigserial PRIMARY KEY,
  user_id     uuid,
  actor       text NOT NULL,
  action      text NOT NULL,
  entity      text NOT NULL,
  entity_id   text NOT NULL DEFAULT '',
  details     jsonb NOT NULL DEFAULT '{}',
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX audit_user_idx ON audit_log(user_id, id DESC);

-- Messaging (see platform/outbox)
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

INSERT INTO orchestrator_definitions (id, name, description, required_integrations, required_permissions, default_config)
VALUES ('job-application',
  'Job Application Orchestrator',
  'Reads job-related emails from your Gmail account and keeps a structured, searchable record of every application, interview, assessment and outcome.',
  ARRAY['gmail'],
  ARRAY['https://www.googleapis.com/auth/gmail.readonly'],
  '{"history_days": 365, "sync_interval_minutes": 15, "batch_size": 25}');
