-- AI service: run-level agent telemetry (additive, nullable; nothing dropped or rewritten).
--
-- The trace is metadata only: step kinds, tool NAMES, outcome codes, latencies and provider token counts. It never holds
-- email text, model text or tool arguments (enforced by the agent trace type and covered by a canary test).

ALTER TABLE processing_runs
  ADD COLUMN IF NOT EXISTS model_calls        int,
  ADD COLUMN IF NOT EXISTS prompt_tokens      int,
  ADD COLUMN IF NOT EXISTS completion_tokens  int,
  ADD COLUMN IF NOT EXISTS reasoning_tokens   int,
  ADD COLUMN IF NOT EXISTS total_tokens       int,
  ADD COLUMN IF NOT EXISTS model_latency_ms   bigint,
  ADD COLUMN IF NOT EXISTS tool_latency_ms    bigint,
  ADD COLUMN IF NOT EXISTS trace              jsonb;
