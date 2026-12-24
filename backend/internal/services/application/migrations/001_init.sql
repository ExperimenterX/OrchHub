-- Application Service schema `applications` (owner role: svc_application). All timestamps are timestamptz (UTC).
-- No foreign keys cross a service boundary: orchestrator_instance_id / source_account_id / user_id are plain uuids that
-- are kept consistent through events. Every query filters by user_id (user-level isolation); every index leads with it.

CREATE TABLE job_applications (
  id                      uuid PRIMARY KEY,
  user_id                 uuid NOT NULL,
  orchestrator_instance_id uuid NOT NULL,
  company                 text NOT NULL CHECK (btrim(company) <> ''),
  company_norm            text NOT NULL,
  role                    text,                         -- NULL when unknown: never fabricated
  role_norm               text,
  job_url                 text,
  external_job_id         text,
  status                  text NOT NULL CHECK (status IN ('APPLIED','ASSESSMENT','SCREENING','INTERVIEW','FINAL_INTERVIEW','OFFER','REJECTED','WITHDRAWN','ACCEPTED')),
  status_event_at         timestamptz,                  -- time of the email that set the current status (orders history)
  interview_round         int CHECK (interview_round IS NULL OR interview_round > 0),
  interview_type          text,
  application_date        timestamptz,
  last_activity_at        timestamptz,
  next_action_at          timestamptz,
  next_action             text,
  notes                   text,
  source_account_id       uuid,
  source_account_email    text,
  manual_fields           text[] NOT NULL DEFAULT '{}', -- fields corrected by the user; automation never overwrites them
  version                 bigint NOT NULL DEFAULT 1,    -- optimistic concurrency token
  created_at              timestamptz NOT NULL DEFAULT now(),
  updated_at              timestamptz NOT NULL DEFAULT now()
);
-- Deliberately NO unique constraint on (company, role): one user may have several applications at a company.
CREATE INDEX job_applications_activity_idx   ON job_applications(user_id, last_activity_at DESC NULLS LAST, id);
CREATE INDEX job_applications_status_idx     ON job_applications(user_id, status);
CREATE INDEX job_applications_company_idx    ON job_applications(user_id, company_norm);
CREATE INDEX job_applications_company_role_idx ON job_applications(user_id, company_norm, role_norm);
CREATE INDEX job_applications_role_idx       ON job_applications(user_id, role_norm) WHERE role_norm IS NOT NULL;
CREATE INDEX job_applications_extjob_idx     ON job_applications(user_id, external_job_id) WHERE external_job_id IS NOT NULL;
CREATE INDEX job_applications_url_idx       ON job_applications(user_id, job_url) WHERE job_url IS NOT NULL;
CREATE INDEX job_applications_next_action_idx ON job_applications(user_id, next_action_at) WHERE next_action_at IS NOT NULL;
CREATE INDEX job_applications_instance_idx   ON job_applications(user_id, orchestrator_instance_id);
CREATE INDEX job_applications_account_idx    ON job_applications(user_id, source_account_id) WHERE source_account_id IS NOT NULL;

-- Append-only history: status transitions, interview events, source references (never email bodies), confidence, actor.
CREATE TABLE application_events (
  id                  uuid PRIMARY KEY,
  user_id             uuid NOT NULL,
  application_id      uuid NOT NULL REFERENCES job_applications(id) ON DELETE CASCADE,
  event_type          text NOT NULL,
  status_from         text,
  status_to           text,
  status_applied      boolean NOT NULL DEFAULT false,   -- false: recorded but did not change the status (stale / manual / APPLIED)
  interview_type      text,
  interview_round     int,
  occurred_at         timestamptz NOT NULL,
  summary             text NOT NULL DEFAULT '',
  scheduled_for       timestamptz,
  deadline            timestamptz,
  source_type         text NOT NULL DEFAULT 'system' CHECK (source_type IN ('email','user','system')),
  source_account_id   uuid,
  source_message_id   text,
  source_thread_id    text,
  source_subject      text,
  source_received_at  timestamptz,
  evidence_excerpt    text,                             -- <= 200 chars
  confidence          real NOT NULL DEFAULT 1 CHECK (confidence >= 0 AND confidence <= 1),
  actor               text NOT NULL CHECK (actor IN ('ai','user','system')),
  idempotency_key     text,
  created_at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX application_events_app_idx    ON application_events(application_id, occurred_at DESC, id);
CREATE INDEX application_events_thread_idx ON application_events(user_id, source_thread_id) WHERE source_thread_id IS NOT NULL;
CREATE INDEX application_events_msg_idx    ON application_events(user_id, source_account_id, source_message_id) WHERE source_message_id IS NOT NULL;
CREATE UNIQUE INDEX application_events_idem ON application_events(user_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

CREATE TABLE application_contacts (
  id              uuid PRIMARY KEY,
  user_id         uuid NOT NULL,
  application_id  uuid NOT NULL REFERENCES job_applications(id) ON DELETE CASCADE,
  name            text NOT NULL DEFAULT '',
  email           text NOT NULL DEFAULT '',
  role            text,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX application_contacts_uq ON application_contacts(application_id, lower(email), lower(name));
CREATE INDEX application_contacts_user_idx ON application_contacts(user_id, application_id);

CREATE TABLE application_tasks (
  id              uuid PRIMARY KEY,
  user_id         uuid NOT NULL,
  application_id  uuid NOT NULL REFERENCES job_applications(id) ON DELETE CASCADE,
  kind            text NOT NULL,
  title           text NOT NULL,
  due_at          timestamptz,
  due_kind        text NOT NULL DEFAULT 'none' CHECK (due_kind IN ('explicit','suggested','none')),
  status          text NOT NULL DEFAULT 'open' CHECK (status IN ('open','done','dismissed')),
  user_edited     boolean NOT NULL DEFAULT false,
  dedupe_key      text NOT NULL,
  source_account_id uuid,
  source_message_id text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, dedupe_key)
);
CREATE INDEX application_tasks_app_idx ON application_tasks(user_id, application_id, status);
CREATE INDEX application_tasks_due_idx ON application_tasks(user_id, due_at) WHERE status = 'open' AND due_at IS NOT NULL;

CREATE TABLE review_items (
  id                       uuid PRIMARY KEY,
  user_id                  uuid NOT NULL,
  orchestrator_instance_id uuid,
  kind                     text NOT NULL CHECK (kind IN ('ambiguous_match','low_confidence','conflicting_information')),
  reason                   text NOT NULL DEFAULT '',
  status                   text NOT NULL DEFAULT 'open' CHECK (status IN ('open','resolved','dismissed')),
  candidate_ids            uuid[] NOT NULL DEFAULT '{}',
  proposed_company         text,
  proposed_role            text,
  proposed_status          text,
  source_account_id        uuid,
  source_message_id        text,
  source_thread_id         text,
  source_subject           text,
  source_received_at       timestamptz,
  evidence_excerpt         text,
  idempotency_key          text,
  created_at               timestamptz NOT NULL DEFAULT now(),
  resolved_at              timestamptz,
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX review_items_user_idx ON review_items(user_id, status, created_at DESC);

-- Replay store for agent mutations: the same (user, key) returns the original result instead of writing twice.
CREATE TABLE idempotency_keys (
  user_id     uuid NOT NULL,
  key         text NOT NULL,
  operation   text NOT NULL,
  result      jsonb NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, key)
);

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
  consumer     text NOT NULL,
  event_id     uuid NOT NULL,
  received_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
