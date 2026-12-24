-- Reconciliation + infrastructure-aware stall detection. Additive and idempotent.
ALTER TABLE executions ADD COLUMN IF NOT EXISTS reconcile_count   int NOT NULL DEFAULT 0;
ALTER TABLE executions ADD COLUMN IF NOT EXISTS last_reconcile_at  timestamptz;

-- Small key/value state of this service (e.g. the Kafka topic ids last seen, used to detect broker data loss).
CREATE TABLE IF NOT EXISTS infra_state (
  key        text        PRIMARY KEY,
  value      text        NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
