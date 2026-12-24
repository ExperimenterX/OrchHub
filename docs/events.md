# Kafka event contracts (v1)

Source of truth: `proto/orchhub/events/v1/events.proto`. Every record is an `Envelope`:

| Field | Meaning |
|---|---|
| `event_id` | uuid; consumers de-duplicate on it (`inbox` table) |
| `type` | payload message name, e.g. `EmailDiscovered` |
| `producer` | `gateway` \| `orchestration` \| `email` \| `ai` \| `application` |
| `user_id` | user context; also the Kafka record key (per-user ordering) |
| `correlation_id` | request / execution id, propagated through gRPC metadata and every derived event |
| `occurred_at` | UTC timestamp |
| `schema_version` | `1` (package `orchhub.events.v1`) |
| `orchestrator_instance_id`, `execution_id` | orchestrator context (empty when not applicable) |

**Versioning.** Additive changes (new fields, new payload types) stay in v1 — consumers ignore unknown fields/payloads.
A breaking change creates `orchhub.events.v2` and `*.v2` topics produced in parallel until every consumer has moved.
**Delivery** is at-least-once (transactional outbox -> relay -> Kafka); consumers are idempotent (inbox) and retry with backoff
before parking a record on `orchhub.dlq.v1` (headers carry error, source topic/partition/offset, consumer group).

## Topics

| Topic | Producer | Consumers |
|---|---|---|
| `orchhub.gateway.v1` | gateway | orchestration, integrations, ai, applications (user-data deletion) |
| `orchhub.orchestration.v1` | orchestration | integrations (sync requests/control/completion), gateway (WebSocket) |
| `orchhub.integrations.v1` | email integration | ai (discovered mail), orchestration (listing progress, failures, account status), gateway |
| `orchhub.ai.v1` | ai | orchestration (settlement), integrations (reference status), gateway |
| `orchhub.applications.v1` | application | gateway (WebSocket), orchestration (`ApplicationChanged` is informational) |
| `orchhub.dlq.v1` | any consumer | operators |

3 partitions each in the local compose stack; key = `user_id`.

## Catalogue

| Event | Producer | Meaning / consumers' reaction |
|---|---|---|
| `SyncRequested{execution_id, instance_id, account_id, kind, since, batch_size}` | orchestration | integrations creates a resumable `sync_run`. kinds: `backfill` (list since `since`), `baseline` (store the current provider cursor, list nothing: "start from now"), `incremental`/`manual` (continue from the stored checkpoint) |
| `SyncControlRequested{execution_id, action}` | orchestration | `pause` / `cancel`: integrations stops at the next checkpoint |
| `SyncStateChanged{execution_id, status, counters, kind}` | orchestration | execution lifecycle + progress; gateway -> WebSocket; **integrations commits the pending cursor to `sync_checkpoints` when `status=completed`** |
| `InstanceChanged{instance_id, status}` | orchestration | gateway -> WebSocket (`orchestrator.updated`) |
| `EmailDiscovered{execution_id, account_id, message_id, thread_id, prefilter}` | integrations | ai starts a processing run for the message (content is fetched by gRPC, never carried in Kafka) |
| `SyncListingProgress{execution_id, discovered, duplicates, enqueued, listing_done, new_history_id}` | integrations | cumulative snapshot; orchestration applies with `GREATEST` |
| `SyncFailed{execution_id, reason, reauth_required}` | integrations | orchestration fails the execution; `reauth_required` sets the instance to `needs_reauth` |
| `AccountStatusChanged{account_id, status}` | integrations | orchestration updates the denormalised account fields / reactivates; gateway notifies |
| `AccountDisconnected{account_id, delete_data}` | integrations | orchestration disables instances; applications deletes that account's data when `delete_data` |
| `EmailProcessingStarted{run_id, ...}` | ai | informational (observability) |
| `EmailProcessingCompleted{run_id, execution_id, message_id, outcome, application_id, review_item_id, tool_calls}` | ai | outcome in `irrelevant|no_change|created|updated|review`; orchestration settles the message exactly once; integrations marks the reference `processed`/`irrelevant` |
| `EmailProcessingFailed{run_id, execution_id, message_id, reason, kind, permanent}` | ai | final failure (retries exhausted or permanent); orchestration settles as failed; integrations marks the reference `failed` |
| `ApplicationChanged{application_id, change, company, status, version}` | applications | emitted by the Application Service in the same transaction as every committed change (agent or user); gateway -> WebSocket |
| `ApplicationTaskChanged{application_id, task_id, change}` | applications | gateway -> WebSocket (`task.*`) |
| `ReviewQueueChanged{review_item_id, change}` | applications | gateway -> WebSocket (`review.*`) |
| `UserDataDeletionRequested{}` | gateway | every service deletes that user's rows |

## The single write path

Application data changes **only** inside Application Service gRPC handlers. The AI Service performs automated changes by calling
those handlers through its MCP tools (`docs/mcp-tools.md`); the gateway calls them for manual corrections. There is no event that
carries an extraction for another service to persist, so the same extraction can never be persisted twice. The Application Service
announces committed changes with `ApplicationChanged` (outbox, same transaction).

## End-to-end flow

```
UI -> GraphQL activateOrchestrator -> configureHistoricalImport -> startTracking
   orchestration: execution + SyncRequested ──────────────► integrations: sync_run, list Gmail
   integrations: EmailDiscovered (per message) + SyncListingProgress ─► ai: processing_run -> agent (MCP tools -> Application gRPC)
   ai: EmailProcessingCompleted|Failed ───────────────────► orchestration: settle message; complete execution
   orchestration: SyncStateChanged(completed) ────────────► integrations: commit cursor
   application: ApplicationChanged / ReviewQueueChanged / ApplicationTaskChanged ─► gateway ─► WebSocket ─► UI refetch
```

## Delivery, retries and dead letters

Delivery is at-least-once; every handler is idempotent (`outbox.Once` inbox key = consumer + event id).

* **Commit rule.** A consumer commits a Kafka offset only after the record is handled, or after it is durably parked as a row in
  the service's `dead_letters` table (and the service's `OnTerminal` hook ran). If parking fails the partition is **blocked**
  (gauge `orchhub_kafka_consumer_blocked`), never skipped.
* **Durable retries.** The retry counter lives in PostgreSQL (`consumer_retries`, one row per consumer + event), so a restart or
  rebalance does not reset it. Backoff is exponential (`KAFKA_RETRY_BASE_MS`, capped by `KAFKA_RETRY_MAX_SECONDS`); after
  `KAFKA_MAX_ATTEMPTS` (default 6) the record is parked as `exhausted`. Handlers return `kafkax.Permanent(err)` for errors that
  can never succeed (parked immediately as `permanent`); undecodable records are parked as `undecodable`. A cancelled (shutdown /
  rebalance) attempt is not charged.
* **DLQ topic.** The copy on `orchhub.dlq.v1` is published asynchronously by the outbox relay from `dead_letters`, so a broker
  outage cannot lose a parked event.
* **Targeted replay.** `dlqctl -service <svc> list | replay <id> [-force] | discard <id> -reason <text>` (reads
  `<SERVICE>_DATABASE_URL` or `DATABASE_URL`, and `KAFKA_BROKERS`) republishes the original envelope to its source topic with
  headers `target-consumer` (only that consumer group processes it), `replay-id` and `replay-of`. The event id is unchanged, so
  inbox keys dedupe; the AI service uses an inbox key `ai#<replay-id>` so a deliberate replay is reprocessed. Replays are audited
  in `dead_letter_replays`.

### Outbox relay

Rows are claimed with a lease in a short transaction (per-key order preserved), published **outside** any transaction with bounded
timeouts (`KAFKA_PUBLISH_TIMEOUT_SECONDS`, default 15), acknowledged per row; a failure releases the lease with exponential backoff
(max 15 s). A poison row is marked `dead_at` and skipped. Housekeeping (`OUTBOX_RETENTION_HOURS` 72, `INBOX_RETENTION_DAYS` 10 and
never below `KAFKA_RETENTION_DAYS` + 1 day, `RETRY_RETENTION_DAYS` 14, `DEAD_LETTER_RETENTION_DAYS` 90 for discarded rows only)
never deletes anything still needed for idempotency or replay.

### Recovery and reconciliation

Kafka is a transport, PostgreSQL is the source of truth. If the broker restarts, is down for a while, or loses its data:

1. Outbox rows stay unpublished and drain in order when it returns.
2. Orchestration's per-minute tick (`Service.Tick`) first checks infrastructure (Kafka, Email, AI, own outbox age). While any is
   down it **holds the stall clock** and fails nothing. Otherwise it detects a changed Kafka topic id (data loss), reconciles, then
   fails stalled executions.
3. `Reconcile` re-drives a silent, unsettled execution after `RECONCILE_GRACE_SECONDS` (default 120), at most 6 times, by sending
   `SyncControlRequested{action: reconcile | reconcile_all}` (or re-publishing `SyncRequested` when it was never seen).
4. Email re-announces the `SyncListingProgress` snapshot and re-emits `EmailDiscovered` for unsettled references (500 per command,
   round-robin); the AI service re-emits the recorded terminal event when an already-settled run is seen again; orchestration
   settles idempotently through `execution_messages`.
5. **Gmail cursor safety.** The cursor is only advanced when no reference of the execution is `failed` and not permanent; pending
   references cause a durable retry. A reference becomes permanent on a `Permanent` AI failure or after 5 re-emits.

### Topics and persistence

`scripts/kafka-topics.sh` (run by `kafka-init`) creates the six topics idempotently (3 partitions, RF 1) and converges retention each
run: `KAFKA_RETENTION_DAYS` (7), `KAFKA_DLQ_RETENTION_DAYS` (30), `KAFKA_RETENTION_BYTES` (-1). The broker's `log.dirs` is on the
`kafkadata` volume (`KAFKA_LOG_DIRS=/var/lib/kafka/data`); the stock image otherwise writes to `/tmp`.

### Metrics

Every service exposes Prometheus text at `GET /metrics` on its health port (`orchhub_outbox_*`, `orchhub_kafka_consumer_*` including
lag and blocked, `orchhub_ai_processing_failures_total`, reconcile counters). `/readyz` includes the consumer check.
