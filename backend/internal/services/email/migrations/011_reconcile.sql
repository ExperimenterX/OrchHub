-- Reconciliation + checkpoint-safety bookkeeping for email references. Additive and idempotent.
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS last_execution_id uuid;        -- execution that last emitted EmailDiscovered for it
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS permanent         boolean NOT NULL DEFAULT false; -- failed for good: never blocks the Gmail cursor
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS reemit_count      int     NOT NULL DEFAULT 0;     -- retries of a failed reference
ALTER TABLE email_references ADD COLUMN IF NOT EXISTS reconcile_at      timestamptz;                     -- last re-drive (round-robin fairness)
CREATE INDEX IF NOT EXISTS email_references_exec_idx ON email_references(last_execution_id, user_id) WHERE last_execution_id IS NOT NULL;
-- references emitted before this migration belong to the run that owned them
UPDATE email_references SET last_execution_id = run_id WHERE last_execution_id IS NULL AND run_id IS NOT NULL AND emitted_at IS NOT NULL;
