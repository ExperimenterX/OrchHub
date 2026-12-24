# Data model and service ownership

One PostgreSQL database (local Postgres for dev/tests, **Supabase** in hosted environments — database only: no Supabase
Auth, Realtime, Storage or generated REST/GraphQL APIs). **One schema and one restricted login role per service**
(`db/bootstrap.sql`). Roles are per *service*, never per end user; user isolation is enforced in every query
(`WHERE user_id = $n` on every statement, `user_id` on every table, composite uniques/indexes lead with `user_id`).

| Service | Role | Schema | Tables (all `uuid` PKs unless noted, `timestamptz` times) |
|---|---|---|---|
| API Gateway (identity module) | `svc_gateway` | `identity` | `users`, `oauth_identities`, `sessions`, `notifications`, `outbox`, `inbox` |
| Orchestration | `svc_orchestration` | `orchestration` | `orchestrator_templates`, `orchestrator_instances`, `executions`, `schedules`, `execution_messages`, `audit_log`, `outbox`, `inbox` |
| Email Integration | `svc_email` | `integrations` | `connected_accounts`, `oauth_credentials`, `oauth_grants`, `sync_checkpoints`, `sync_runs`, `email_references`, `outbox`, `inbox` |
| AI | `svc_ai` | `ai` | `processing_runs`, `extraction_results`, `outbox`, `inbox` |
| Application | `svc_application` | `applications` | `job_applications`, `application_events`, `application_contacts`, `application_tasks`, `review_items`, `idempotency_keys`, `outbox`, `inbox` |

Rules: **no cross-schema foreign keys** (other services' ids are plain `uuid` columns kept consistent by events);
**no cross-service table access** (a role has no privilege outside its schema; proven by `db/verify_isolation.sql`);
versioned migrations `backend/internal/services/<svc>/migrations/NNN_name.sql` applied in order by the service itself
(`platform/pg.Migrate`, advisory-locked, `schema_migrations` per schema) — never edited after release, only appended.
Outbox/inbox tables are the standard ones from `platform/outbox`.

**Migration strategy per schema (non-destructive).** `identity`, `integrations`, `applications` are *new* schemas: each
service ships a fresh `001_init.sql` for them. `orchestration` and `ai` already exist on dev databases created by the
first iteration (with `001_init.sql` applied), so those two services **keep `001_init.sql` byte-for-byte unchanged** and
append `002_mvp_model.sql`, which evolves the old tables in place with `ALTER TABLE ... RENAME` / `ADD COLUMN` / `CREATE TABLE`
and backfills (e.g. old `enabled` instance becomes `active` + `onboarding_completed_at`). A fresh database (Supabase) runs `001`
then `002` and ends in the same final shape. Migrations never `DROP` a table/column that holds data and never `TRUNCATE`;
retired tables are left in place and called out in the migration header.

## Entity relationship diagram

Solid lines are real foreign keys *inside* a schema; dashed lines are logical references across services (events/gRPC only).

```mermaid
erDiagram
  %% ---------------- identity (gateway) ----------------
  users ||--o{ oauth_identities : "has"
  users ||--o{ sessions : "has"
  users ||--o{ notifications : "receives"
  users { uuid id PK  text email UK  text display_name  text picture_url  timestamptz created_at }
  oauth_identities { uuid id PK  uuid user_id FK  text provider  text subject  text email }
  sessions { uuid id PK  uuid user_id FK  bytea token_hash UK  timestamptz expires_at  timestamptz revoked_at  timestamptz last_seen_at }

  %% ---------------- orchestration ----------------
  orchestrator_templates ||--o{ orchestrator_instances : "instantiated as"
  orchestrator_instances ||--o{ executions : "runs"
  orchestrator_instances ||--|| schedules : "scheduled by"
  executions ||--o{ execution_messages : "settles"
  orchestrator_templates { text id PK  text name  text availability  text icon  int sort_order }
  orchestrator_instances { uuid id PK  uuid user_id  text template_id FK  text status  uuid account_id  text history_window }
  executions { uuid id PK  uuid instance_id FK  uuid user_id  text kind  text status  int discovered  int processed }
  schedules { uuid instance_id PK  bool enabled  int interval_minutes  timestamptz next_run_at }
  execution_messages { uuid execution_id FK  text account_id  text message_id }

  %% ---------------- integrations (email) ----------------
  connected_accounts ||--|| oauth_credentials : "secured by"
  connected_accounts ||--o{ sync_checkpoints : "cursor per instance"
  connected_accounts ||--o{ email_references : "lists"
  connected_accounts { uuid id PK  uuid user_id  text provider  text email  text status  text_array scopes }
  oauth_credentials { uuid account_id PK  bytea enc_access  bytea enc_refresh  timestamptz token_expiry }
  sync_checkpoints { uuid id PK  uuid account_id FK  uuid instance_id  text history_id  timestamptz updated_at }
  email_references { uuid id PK  uuid user_id  uuid account_id FK  text provider_message_id  text thread_id  text status }

  %% ---------------- ai ----------------
  processing_runs ||--o| extraction_results : "produces"
  processing_runs { uuid id PK  uuid user_id  uuid instance_id  uuid account_id  text message_id  text status  text outcome  int tool_calls }
  extraction_results { uuid id PK  uuid run_id FK  uuid user_id  jsonb result  real confidence }

  %% ---------------- applications ----------------
  job_applications ||--o{ application_events : "history"
  job_applications ||--o{ application_contacts : "contacts"
  job_applications ||--o{ application_tasks : "tasks"
  job_applications { uuid id PK  uuid user_id  uuid orchestrator_instance_id  text company  text company_norm  text role  text role_norm  text status  int interview_round  bigint version }
  application_events { uuid id PK  uuid application_id FK  text event_type  text status_from  text status_to  text interview_type  int interview_round  real confidence  text actor  text idempotency_key }
  application_contacts { uuid id PK  uuid application_id FK  text name  text email }
  application_tasks { uuid id PK  uuid application_id FK  text kind  text title  timestamptz due_at  text status }
  review_items { uuid id PK  uuid user_id  text kind  text status  uuid_array candidate_ids }

  %% ---------------- logical (cross-service) references: ids only, no FK ----------------
  users ||..o{ orchestrator_instances : "user_id"
  connected_accounts ||..o{ orchestrator_instances : "account_id"
  orchestrator_instances ||..o{ job_applications : "orchestrator_instance_id"
  connected_accounts ||..o{ job_applications : "source_account_id"
  email_references ||..o{ processing_runs : "message"
  processing_runs ||..o{ application_events : "evidence"
  job_applications ||..o{ review_items : "candidate_ids"
```

## Table specifications

Common: `id uuid PRIMARY KEY` (generated by the service with `uuid.New()`; no database defaults that couple to extensions),
`created_at timestamptz NOT NULL DEFAULT now()`, `updated_at` where rows mutate. CHECK constraints guard every enum-like column.

### identity (gateway)
* `users(id, email UNIQUE (lower), display_name, picture_url, created_at, last_login_at)`.
* `oauth_identities(id, user_id -> users ON DELETE CASCADE, provider 'google', subject, email, email_verified, created_at, UNIQUE(provider, subject))` — Google sign-in identity (OpenID Connect: scopes `openid email profile` **only**; no mailbox access).
* `sessions(id, user_id -> users ON DELETE CASCADE, token_hash bytea UNIQUE (sha256 of the opaque cookie token — the token itself is never stored), created_at, expires_at, last_seen_at, revoked_at, user_agent text)`; idle + absolute expiry; revoke on logout; index `(user_id)`, `(expires_at)`.
* `notifications(id bigserial, user_id, topic, payload jsonb, created_at)` — WebSocket replay log (not a lasting record; pruned after N days).

### orchestration
* `orchestrator_templates(id text PK, name, description, availability CHECK in ('available','coming_soon'), icon, required_integrations text[], required_permissions text[], default_config jsonb, sort_order)` — seeded: `job-application` (available), `customer-tracking`, `medical-bills`, `financial-bills` (coming_soon).
* `orchestrator_instances(id, user_id, template_id -> templates, status CHECK in (initializing, awaiting_integration, awaiting_configuration, ready, active, paused, needs_reauth, disabled), account_id uuid NULL, account_email, account_status, history_window CHECK in ('24h','7d','30d','now') NULL, config jsonb, health, last_error, last_run_at, last_success_at, onboarding_completed_at NULL, created_at, updated_at, UNIQUE(user_id, template_id))`.
* `executions(id, instance_id -> instances ON DELETE CASCADE, user_id, kind CHECK in (backfill, baseline, incremental, manual), status CHECK in (queued, running, paused, completed, failed, cancelled), params jsonb, listing_done, discovered, duplicates, enqueued, processed, relevant, apps_created, apps_updated, failed, llm_failures, provider_errors, pending_history_id, error, correlation_id, created_at, started_at, finished_at, last_progress_at)`; partial unique index gives **one active execution per instance**.
* `schedules(instance_id PK -> instances ON DELETE CASCADE, user_id, enabled, interval_minutes CHECK >= 1, next_run_at, last_run_at, updated_at)` — the scheduler polls `enabled AND next_run_at <= now()` (FOR UPDATE SKIP LOCKED).
* `execution_messages(execution_id -> executions ON DELETE CASCADE, account_id, message_id, outcome, settled_at, PRIMARY KEY(execution_id, message_id))` — each message settles an execution exactly once.
* `audit_log(id bigserial, user_id, actor, action, entity, entity_id, details jsonb, created_at)`.

### integrations (email)
* `connected_accounts(id, user_id, provider 'gmail', email, status CHECK in (active, expired, revoked, disconnected), scopes text[], created_at, updated_at, UNIQUE(user_id, provider, email))` — **no tokens here**.
* `oauth_credentials(account_id PK -> connected_accounts ON DELETE CASCADE, enc_access bytea, enc_refresh bytea, token_expiry, key_version int, updated_at)` — AES-GCM ciphertext only; nothing outside this service can ever read it.
* `oauth_grants(id, user_id NULL, email, enc_payload bytea, scopes, expires_at)` — short-lived (10 min) handle between code exchange and save; deleted on use / expiry.
* `sync_checkpoints(id, user_id, account_id -> connected_accounts, instance_id uuid, history_id text, last_synced_at, updated_at, UNIQUE(account_id, instance_id))` — the provider cursor, **owned here** (committed when orchestration reports the execution completed).
* `sync_runs(execution_id PK, user_id, account_id, instance_id, kind, status, page_token, pending_history_id, listing_done, discovered, duplicates, enqueued, provider_errors, attempts, next_run_at, since, batch_size, created_at, updated_at)` — resumable listing work.
* `email_references(id, user_id, account_id -> connected_accounts ON DELETE CASCADE, provider_message_id, thread_id, internal_date, status CHECK in (pending, processed, irrelevant, failed), error, processed_at, created_at, UNIQUE(account_id, provider_message_id))` — **references only; no subject/body/snippet is stored**.

### ai
* `processing_runs(id, user_id, instance_id, execution_id, account_id, message_id, attempt_key text, status CHECK in (running, completed, failed), outcome, application_id, review_item_id, tool_calls int, model, error, started_at, finished_at, UNIQUE(account_id, message_id, attempt_key))` — one row per agent run; the unique key is what makes duplicate `EmailDiscovered` deliveries a no-op.
* `extraction_results(id, run_id -> processing_runs ON DELETE CASCADE, user_id, result jsonb, confidence real, model, created_at)` — the **validated structured fields only** (company, role, status, dates, ...); never the email body, never raw LLM text/tool transcripts.

### applications
* `job_applications(id, user_id, orchestrator_instance_id uuid NOT NULL, company text NOT NULL, company_norm text NOT NULL, role text NULL, role_norm text NULL, job_url, external_job_id, status CHECK in (APPLIED, ASSESSMENT, SCREENING, INTERVIEW, FINAL_INTERVIEW, OFFER, REJECTED, WITHDRAWN, ACCEPTED), status_event_at timestamptz (time of the email that set the status), interview_round int NULL CHECK > 0, interview_type text NULL, application_date, last_activity_at, next_action_at, next_action text, notes, source_account_id uuid, source_account_email, manual_fields text[] NOT NULL DEFAULT '{}', version bigint NOT NULL DEFAULT 1, created_at, updated_at)`. Indexes (all lead with `user_id`): `(user_id, last_activity_at DESC NULLS LAST, id)`, `(user_id, status)`, `(user_id, company_norm)`, `(user_id, company_norm, role_norm)`, partial `(user_id, external_job_id) WHERE external_job_id IS NOT NULL`, partial `(user_id, next_action_at) WHERE next_action_at IS NOT NULL`, `(user_id, orchestrator_instance_id)`. **No uniqueness on (company, role)**: a user may legitimately have several applications at one company, even for the same role at different times.
* `application_events(id, user_id, application_id -> job_applications ON DELETE CASCADE, event_type, status_from, status_to, status_applied bool, interview_type, interview_round, occurred_at, summary, scheduled_for, deadline, source_type, source_account_id, source_message_id, source_thread_id, source_subject, source_received_at, evidence_excerpt (<=200 chars), confidence real CHECK 0..1, actor CHECK in (ai,user,system), idempotency_key, created_at)`. `UNIQUE(user_id, idempotency_key)`; index `(application_id, occurred_at DESC, id)`; index `(user_id, source_thread_id)` for thread matching. **Append-only** (status history is never rewritten).
* `application_contacts(id, user_id, application_id -> ON DELETE CASCADE, name, email, role, created_at, UNIQUE(application_id, lower(email), lower(name)))`.
* `application_tasks(id, user_id, application_id -> ON DELETE CASCADE, kind, title, due_at, due_kind CHECK in (explicit, suggested, none), status CHECK in (open, done, dismissed), user_edited, dedupe_key, source message ref, created_at, updated_at, UNIQUE(user_id, dedupe_key))`.
* `review_items(id, user_id, orchestrator_instance_id, kind CHECK in (ambiguous_match, low_confidence, conflicting_information), reason, status CHECK in (open, resolved, dismissed), candidate_ids uuid[], proposed_company, proposed_role, proposed_status, source message ref, idempotency_key, created_at, resolved_at, UNIQUE(user_id, idempotency_key))`.
* `idempotency_keys(user_id, key, operation, result jsonb, created_at, PRIMARY KEY(user_id, key))` — replay returns the stored result.

## Mapping from the first local iteration (never deployed; synthetic data only)

| Previous (per-service schema) | New home | Change |
|---|---|---|
| `gateway.users` | `identity.users` | + display_name, picture_url, last_login_at; identity moved to `oauth_identities`; JWT cookies replaced by `sessions` |
| `gateway.notifications/outbox/inbox` | `identity.*` | unchanged |
| `orchestration.orchestrator_definitions` | `orchestration.orchestrator_templates` | + availability, icon, sort_order; 3 coming-soon seeds |
| `orchestration.orchestrator_instances` | same name | UNIQUE(user_id, template_id); account nullable; onboarding states; history_window |
| `orchestration.sync_jobs` | `orchestration.executions` | kinds backfill/baseline/incremental/manual; cursor moved to integrations |
| `orchestration.sync_job_settled` | `orchestration.execution_messages` | + outcome |
| (none) | `orchestration.schedules` | new |
| `email.connected_accounts` | `integrations.connected_accounts` + `integrations.oauth_credentials` | tokens split out |
| `email.sync_runs` | `integrations.sync_runs` + `integrations.sync_checkpoints` | cursor persisted per (account, instance) |
| `email.processed_emails` | `integrations.email_references` | references only |
| `ai.ai_extractions` | `ai.extraction_results` + `ai.processing_runs` | run lifecycle added; old table left in place |
| `application.applications` | `applications.job_applications` | new status set, interview round/type, version, instance id, external_job_id; `confirmed`/outreach concept removed |
| `application.application_activities` | `applications.application_events` | status transitions, confidence, actor, source refs, idempotency |
| `application.application_sources` | folded into `application_events` source columns | |
| `application.recruiter_contacts` | `applications.application_contacts` | |
| `application.application_tasks`, `review_items` | same names | extended |
| per-service `audit_log` | `orchestration.audit_log` (+ `applications.application_events` for application changes) | |
| `jobs` (Postgres queue) | removed | replaced by Kafka + outbox in the earlier refactor |

The previous `gateway`, `email`, `application` schemas are **left in place, untouched** by the new bootstrap and
migrations (nothing is dropped or truncated); they only hold synthetic dev data. Remove them yourself when you no longer
need them: `DROP SCHEMA gateway, email, application CASCADE;` (not executed by anything in this repository).
