-- AI service, MVP model (appended migration; 001_init.sql is unchanged).
--
-- Adds the agent run lifecycle:
--   processing_runs     one row per agent run over one discovered email (and execution). Metadata only.
--   extraction_results  the VALIDATED structured fields the run produced. Never the email body, never raw LLM text or
--                       tool transcripts.
--
-- RETIRED (left in place, nothing dropped/truncated): ai_extractions (001). It is no longer written; rows for a user are
-- still removed on UserDataDeletionRequested. Other services' ids are plain text values, never foreign keys.

CREATE TABLE processing_runs (
  id             uuid PRIMARY KEY,
  user_id        text NOT NULL,
  instance_id    text NOT NULL DEFAULT '',
  execution_id   text NOT NULL DEFAULT '',
  account_id     text NOT NULL,
  message_id     text NOT NULL,
  -- one run per (account, message, attempt_key); attempt_key = execution id, so a message re-discovered by a LATER
  -- execution is processed (idempotently) and settled for that execution, while a duplicate delivery is a no-op
  attempt_key    text NOT NULL DEFAULT 'v1',
  status         text NOT NULL DEFAULT 'running' CHECK (status IN ('running','completed','failed')),
  outcome        text CHECK (outcome IS NULL OR outcome IN ('irrelevant','no_change','created','updated','review')),
  application_id text,
  review_item_id text,
  tool_calls     int NOT NULL DEFAULT 0,
  model          text NOT NULL DEFAULT '',
  error          text,
  started_at     timestamptz NOT NULL DEFAULT now(),
  finished_at    timestamptz,
  UNIQUE (account_id, message_id, attempt_key)
);
CREATE INDEX processing_runs_user_idx ON processing_runs(user_id, started_at DESC);
CREATE INDEX processing_runs_exec_idx ON processing_runs(execution_id) WHERE execution_id <> '';

CREATE TABLE extraction_results (
  id          uuid PRIMARY KEY,
  run_id      uuid NOT NULL REFERENCES processing_runs(id) ON DELETE CASCADE,
  user_id     text NOT NULL,
  result      jsonb NOT NULL,          -- validated structured fields only (company, role, status, dates, ...)
  confidence  real NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
  model       text NOT NULL DEFAULT '',
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX extraction_results_run_idx ON extraction_results(run_id);
CREATE INDEX extraction_results_user_idx ON extraction_results(user_id);
