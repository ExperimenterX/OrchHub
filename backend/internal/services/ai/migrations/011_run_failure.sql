-- Failure classification of a settled run, so a re-drive (reconciliation after a broker outage / data loss) can
-- re-announce exactly the outcome that was recorded. Additive and idempotent.
ALTER TABLE processing_runs ADD COLUMN IF NOT EXISTS failure_kind text;
ALTER TABLE processing_runs ADD COLUMN IF NOT EXISTS failure_permanent boolean;
