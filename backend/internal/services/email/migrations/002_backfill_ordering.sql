-- Oldest-first backfill emission. These objects were added to 001_init.sql before its first release; this migration
-- brings databases that had already applied the earlier 001 (local dev) to the same shape. It is idempotent:
-- on a fresh database 001 already created everything and every statement below is a no-op. Additive only.
CREATE SEQUENCE IF NOT EXISTS email_references_list_seq;
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS run_id uuid;
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS list_seq bigint NOT NULL DEFAULT nextval('email_references_list_seq');
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS emitted_at timestamptz;
CREATE INDEX IF NOT EXISTS email_references_run_idx ON email_references(run_id, list_seq) WHERE run_id IS NOT NULL;
ALTER TABLE sync_runs ADD COLUMN IF NOT EXISTS listing_complete boolean NOT NULL DEFAULT false;
-- references recorded by the earlier code were already emitted when listed: mark them so a resume never re-emits them
UPDATE email_references SET emitted_at = COALESCE(emitted_at, created_at) WHERE emitted_at IS NULL AND status <> 'pending';
