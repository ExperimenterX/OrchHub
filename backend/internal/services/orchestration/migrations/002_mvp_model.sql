-- MVP model: templates, onboarding state machine, executions, schedules.
-- NON-DESTRUCTIVE evolution of the tables created by 001_init.sql (renames, ADD COLUMN, new tables, backfills).
-- Nothing is truncated and no table/column holding data is dropped. Only CHECK constraints are replaced (widened).
-- Duplicate instances for one (user, template) are NOT merged or deleted: the migration aborts instead (see the guard below).
-- Left in place on purpose (now unused): orchestrator_instances.history_id (the provider cursor is owned by the
-- Email Integration Service).

-- ---- templates --------------------------------------------------------------------------------------------------
ALTER TABLE orchestrator_definitions RENAME TO orchestrator_templates;
ALTER TABLE orchestrator_templates
  ADD COLUMN availability text NOT NULL DEFAULT 'available' CHECK (availability IN ('available','coming_soon')),
  ADD COLUMN icon text NOT NULL DEFAULT '',
  ADD COLUMN sort_order int NOT NULL DEFAULT 100;

UPDATE orchestrator_templates
   SET name = 'Job Application Tracking', icon = 'briefcase', sort_order = 10,
       default_config = '{"sync_interval_minutes": 15, "batch_size": 25}'
 WHERE id = 'job-application';

INSERT INTO orchestrator_templates (id, name, description, required_integrations, required_permissions, default_config, availability, icon, sort_order)
VALUES
  ('customer-tracking', 'Customer Tracking', 'Track customer conversations, follow-ups and renewals from your inbox.',
   ARRAY['gmail'], ARRAY[]::text[], '{}', 'coming_soon', 'users', 20),
  ('medical-bills', 'Medical Bills Tracking', 'Collect medical bills and insurance statements and keep track of what is due.',
   ARRAY['gmail'], ARRAY[]::text[], '{}', 'coming_soon', 'heart-pulse', 30),
  ('financial-bills', 'Financial Bills Tracking', 'Collect utility, card and subscription bills and never miss a due date.',
   ARRAY['gmail'], ARRAY[]::text[], '{}', 'coming_soon', 'wallet', 40)
ON CONFLICT (id) DO NOTHING;

-- ---- instances ---------------------------------------------------------------------------------------------------
ALTER TABLE orchestrator_instances RENAME COLUMN definition_id TO template_id;
ALTER TABLE orchestrator_instances ALTER COLUMN account_id DROP NOT NULL;
ALTER TABLE orchestrator_instances DROP CONSTRAINT IF EXISTS orchestrator_instances_status_check;
ALTER TABLE orchestrator_instances ALTER COLUMN status SET DEFAULT 'initializing';
ALTER TABLE orchestrator_instances
  ADD COLUMN history_window text CHECK (history_window IN ('24h','7d','30d','now')),
  ADD COLUMN onboarding_completed_at timestamptz;

-- The new UNIQUE(user_id, template_id) cannot hold duplicates that the old (user, definition, account) uniqueness allowed.
-- This migration NEVER deletes or merges rows: if duplicates exist it aborts (the whole migration is one transaction, so
-- nothing is changed) and an operator must decide how to resolve them. Check beforehand with:
--   SELECT user_id, template_id, count(*) FROM orchestrator_instances GROUP BY 1,2 HAVING count(*) > 1;
DO $$
DECLARE n int;
BEGIN
  SELECT count(*) INTO n FROM (SELECT 1 FROM orchestrator_instances GROUP BY user_id, template_id HAVING count(*) > 1) d;
  IF n > 0 THEN
    RAISE EXCEPTION 'orchestration migration 002 aborted: % (user, template) pair(s) have more than one orchestrator instance; resolve them manually (nothing was changed)', n;
  END IF;
END $$;

-- status mapping: enabled -> active (onboarding was completed by definition)
UPDATE orchestrator_instances SET status = 'active', onboarding_completed_at = COALESCE(onboarding_completed_at, created_at)
 WHERE status = 'enabled';
UPDATE orchestrator_instances SET onboarding_completed_at = COALESCE(onboarding_completed_at, created_at)
 WHERE status IN ('paused','needs_reauth') AND onboarding_completed_at IS NULL;
ALTER TABLE orchestrator_instances ADD CONSTRAINT orchestrator_instances_status_check CHECK (status IN
  ('initializing','awaiting_integration','awaiting_configuration','ready','active','paused','needs_reauth','disabled'));

ALTER TABLE orchestrator_instances DROP CONSTRAINT IF EXISTS orchestrator_instances_user_id_definition_id_account_id_key;
ALTER TABLE orchestrator_instances ADD CONSTRAINT orchestrator_instances_user_template_key UNIQUE (user_id, template_id);
ALTER INDEX orch_inst_status_idx RENAME TO orchestrator_instances_status_idx;

-- ---- executions --------------------------------------------------------------------------------------------------
ALTER TABLE sync_jobs RENAME TO executions;
ALTER TABLE executions DROP CONSTRAINT IF EXISTS sync_jobs_kind_check;
UPDATE executions SET kind = 'backfill' WHERE kind IN ('initial','resync');
ALTER TABLE executions ADD CONSTRAINT executions_kind_check CHECK (kind IN ('backfill','baseline','incremental','manual'));
ALTER TABLE executions RENAME COLUMN new_history_id TO pending_history_id;
ALTER TABLE executions ADD COLUMN last_progress_at timestamptz;
UPDATE executions SET last_progress_at = COALESCE(finished_at, started_at, created_at);
ALTER INDEX sync_jobs_instance_idx RENAME TO executions_instance_idx;
ALTER INDEX sync_jobs_user_idx RENAME TO executions_user_idx;
ALTER INDEX sync_jobs_one_active RENAME TO executions_one_active;
CREATE INDEX executions_stalled_idx ON executions(last_progress_at) WHERE status IN ('queued','running');

ALTER TABLE sync_job_settled RENAME TO execution_messages;
ALTER TABLE execution_messages RENAME COLUMN sync_job_id TO execution_id;

-- ---- schedules ---------------------------------------------------------------------------------------------------
CREATE TABLE schedules (
  instance_id      uuid PRIMARY KEY REFERENCES orchestrator_instances(id) ON DELETE CASCADE,
  user_id          uuid NOT NULL,
  enabled          boolean NOT NULL DEFAULT false,
  interval_minutes int NOT NULL DEFAULT 15 CHECK (interval_minutes >= 1),
  next_run_at      timestamptz,
  last_run_at      timestamptz,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX schedules_due_idx ON schedules(next_run_at) WHERE enabled;
CREATE INDEX schedules_user_idx ON schedules(user_id);

INSERT INTO schedules (instance_id, user_id, enabled, interval_minutes, next_run_at, last_run_at)
SELECT i.id, i.user_id, i.status = 'active',
       GREATEST(1, COALESCE((i.config->>'sync_interval_minutes')::int, 15)),
       CASE WHEN i.status = 'active'
            THEN COALESCE(i.last_run_at, now()) + GREATEST(1, COALESCE((i.config->>'sync_interval_minutes')::int, 15)) * interval '1 minute' END,
       i.last_run_at
  FROM orchestrator_instances i
ON CONFLICT (instance_id) DO NOTHING;
