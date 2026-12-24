# OrchHub architecture (microservices)

OrchHub is five independently runnable Go services in one monorepo. Each is its own OS process, container,
configuration, health surface and lifecycle. There is **no** in-process calling between services: they interact only through
gRPC (synchronous), Kafka (asynchronous) and — for the browser — GraphQL and WebSocket at the gateway.

```
        browser (React)  ── GraphQL /graphql · REST /auth/* · WebSocket /ws ──►  ┌──────────────────────┐
                                                                                  │ API Gateway          │ schema identity
                                                                                  │ (identity module)    │ users, oauth_identities, sessions
                                                                                  └─┬──────┬───────────┬─┘
                                                                  gRPC             │      │           │ gRPC
                          ┌────────────────────────────────────────────────────────┘      │           └───────────────┐
                          ▼                                                               ▼                           ▼
              ┌────────────────────┐   gRPC GetAccount/ListAccounts   ┌──────────────────────┐          ┌───────────────────────┐
              │ Orchestration      │ ───────────────────────────────► │ Email Integration    │          │ Application           │
              │ schema orchestration│                                 │ schema integrations  │          │ schema applications   │
              └─────────┬──────────┘                                  └──────────┬───────────┘          └───────────▲───────────┘
                        │ SyncRequested                                          │ EmailDiscovered                    │ gRPC (MCP tools)
                        └──────────────────►  K A F K A  ◄───────────────────────┤                                    │
                                              (events v1)                        ▼                                    │
                                                                      ┌──────────────────────┐   find/get/create/update/
                                          gRPC GetMessage             │ AI Service (agent)   │   record/task/review
                                  ◄───────────────────────────────────│ schema ai            │───────────────────────┘
                                                                      └──────────────────────┘
```

## Services

| Service | Binary | Owns (role → schema) | Exposes | Consumes (Kafka) | Calls (gRPC) |
|---|---|---|---|---|---|
| **API Gateway** (+ identity module) | `cmd/gateway` | `svc_gateway` → `identity` | HTTP :8080 `/graphql`, `/ws`, `/auth/*` | all service topics (WebSocket push); gateway topic for nothing | orchestration, email, application |
| **Orchestration** | `cmd/orchestration` | `svc_orchestration` → `orchestration` | gRPC `OrchestrationService` | integrations, ai, gateway | email (`GetAccount`, `ListAccounts`), ai (`GetStatus`) |
| **Email Integration** | `cmd/email` | `svc_email` → `integrations` | gRPC `EmailIntegrationService` | orchestration, ai, gateway | – |
| **AI** (agent + MCP tools) | `cmd/ai` | `svc_ai` → `ai` | gRPC `AIService` | integrations, gateway | email (`GetMessage`), application (all agent RPCs) |
| **Application** | `cmd/application` | `svc_application` → `applications` | gRPC `ApplicationService` | integrations (`AccountDisconnected`), gateway | – |

The identity module stays inside the gateway for the MVP (no sixth service): it only needs the same trust boundary as the
HTTP edge, shares its lifecycle, and nothing else reads identity tables. It can be extracted later without contract changes
because it is a separate schema and package (`internal/services/gateway`).

Ports (compose network): gRPC `:9000`, admin/health `:8081`, gateway HTTP `:8080`. Host ports (unique, to avoid clashes): UI
`15173`, gateway `18080`, Postgres `15544`, Kafka `19092`.

## Contracts

* `proto/orchhub/<service>/v1/*.proto` — gRPC. `proto/orchhub/events/v1/events.proto` — Kafka payloads (`docs/events.md`).
  `proto/orchhub/common/v1/common.proto` — shared value types. Generated Go is committed under `backend/internal/gen/`
  (`make proto` regenerates).
* GraphQL: `docs/graphql-schema.graphql` is the single frontend API; the gateway embeds an identical copy (tested).
* MCP tools (agent -> Application Service): `docs/mcp-tools.md`.
* Data model / ERD / schema ownership: `docs/data-model.md`.

## Pipeline

1. UI `activateOrchestrator` (idempotent) → Orchestration resolves the user's Gmail account state.
2. Gmail read authorization (separate from Google sign-in) if needed → user picks the history window → `configureHistoricalImport`
   → user confirms → `startTracking`.
3. Orchestration creates an execution and emits **`SyncRequested`** (backfill | baseline (“from now”) | incremental | manual).
4. Email Integration lists Gmail with checkpoints, stores message **references**, emits **`EmailDiscovered`** + **`SyncListingProgress`**.
   Mailbox content never travels through Kafka.
5. AI Service starts a processing run, fetches the message by gRPC, runs the agent: **MCP tools → Application Service gRPC** is the
   *only* path that creates or changes application data. It emits `EmailProcessingStarted/Completed/Failed`.
6. Orchestration settles every message exactly once, completes the execution, and emits `SyncStateChanged(completed)`;
   Email Integration then commits the provider cursor (`sync_checkpoints`).
7. Application Service emits `ApplicationChanged` / `ApplicationTaskChanged` / `ReviewQueueChanged` after each committed change;
   the gateway turns Kafka events into user-scoped WebSocket messages and the UI refetches the affected GraphQL queries.
8. A scheduler in Orchestration starts incremental executions in the background — the browser does not have to stay open.

### Reliability rules

* **Transactional outbox**: services never publish to Kafka directly from handlers; they insert into their own `outbox` in the same
  DB transaction as the state change (`platform/outbox.Emit`), a relay publishes (at-least-once).
* **Inbox idempotency**: consumers call `outbox.Once(tx, consumer, event_id)` in the transaction that applies the event.
* **Idempotent tools**: agent mutations carry server-generated idempotency keys; the Application Service replays stored results.
* **Optimistic concurrency** (`job_applications.version`) for user corrections; row-locked, event-time-ordered status updates for agents.
* Kafka key = `user_id`; durable PostgreSQL-backed retries with backoff, then a `dead_letters` row (copied to `orchhub.dlq.v1`, replayable with `dlqctl`); see `docs/events.md#delivery-retries-and-dead-letters`. gRPC: retries on `UNAVAILABLE`, default 15 s deadline,
  correlation id in metadata and envelopes.
* Watchdog: executions without progress are failed after `EXECUTION_STALL_MINUTES` so nothing hangs forever.

## Security model

* Sessions are server-side (opaque cookie, only a SHA-256 stored, idle + absolute expiry, revocable). Google sign-in is OpenID
  Connect with state + nonce + PKCE and requests identity scopes only. Gmail read access is a separate, explicit consent
  (`gmail.readonly` only; **no `gmail.modify`, no mark-as-read** in this iteration).
* OAuth tokens live only in `integrations.oauth_credentials` (AES-GCM). No service other than Email Integration can read them.
* Every query and mutation is scoped by `user_id`; foreign ids are indistinguishable from missing ids (`NOT_FOUND`).
* LLM output and email content are untrusted: the agent can only call 7 narrow tools with server-injected user context, validated
  arguments, id provenance, budgets and idempotency (`docs/mcp-tools.md`). Bodies and transcripts are never persisted.
* Service-to-service transport is plaintext gRPC inside the private network; add mTLS/service tokens before any multi-host deployment.

### Authentication

- **Google sign-in (gateway, identity only).** OIDC authorization code + PKCE (S256) + `state` + `nonce`, scopes
  `openid email profile`. The browser only holds the opaque `state` in an HttpOnly cookie; the nonce and PKCE verifier are
  a one-time server-side record (`identity.oidc_logins`, consumed atomically, 10 minute TTL), so a replayed callback is
  refused even with the cookie. The ID token is verified by `platform/idtoken`: RS256 signature against Google's JWKS
  (cached per `Cache-Control`, refreshed once on an unknown `kid`, rate limited, stale keys kept through an outage),
  issuer (`https://accounts.google.com` / `accounts.google.com`), audience = `GOOGLE_CLIENT_ID`, `exp`/`iat` with a 2 minute
  leeway, nonce, `sub`, and `email` + `email_verified`. `alg` other than RS256 is rejected. `GOOGLE_JWKS_URL` /
  `GOOGLE_ISSUER` override the endpoints (tests).
- **Gmail read authorization (email service).** A separate flow with scope `gmail.readonly` only (+ `openid email` to learn
  the mailbox address), `access_type=offline`, `prompt=consent`, `include_granted_scopes=false`. The consent's ID token is
  verified the same way before its email is trusted; grants that include anything broader than read-only are refused.
  Only GET requests are ever sent to Gmail (guarded by a test); nothing is modified, deleted, sent or marked read.
- **Tokens at rest.** AES-256-GCM with `TOKEN_ENC_KEY` (base64 of 32 bytes). Each row records `key_version`
  (`TOKEN_ENC_KEY_VERSION`, default 1; 2 when `TOKEN_ENC_KEY_PREVIOUS` is set). Rotation: set the new key as
  `TOKEN_ENC_KEY`, the old one as `TOKEN_ENC_KEY_PREVIOUS` (decrypt-only); at start-up stored credentials are re-sealed under
  the current key; afterwards the previous key can be removed.
- **Refresh.** Access tokens are refreshed on demand, single flight per account (in-process mutex + `SELECT ... FOR UPDATE`,
  so several replicas never race). A rotated refresh token is persisted encrypted together with the new access token,
  expiry and key version in one statement. `invalid_grant` (revoked/expired) maps to `ErrAuth`: the account becomes
  `expired`, `AccountStatusChanged{expired}` is emitted and the orchestrator moves to `needs_reauth`. Token-endpoint
  outages (5xx/network) are retried and never expire an account. A consent that yields no refresh token is refused
  (`auth_error=refresh_token_missing`) instead of saving an account that would die within the hour; credentials without a
  refresh token that are expired surface as `ErrAuth`.
- **Dev auth fails closed.** `DEV_AUTH=true` (gateway) or `GMAIL_PROVIDER=fake` (email) refuse to start when `ENV=production`
  or `PUBLIC_URL` is not `localhost` / `127.0.0.1` / `*.local`. (`ALLOW_INSECURE_DEV_AUTH_FOR_TESTS` exists for tests only.)
- **Sync is independent of the browser.** Synchronisation is driven by the Orchestration scheduler and Kafka; the Email
  service uses only the stored (encrypted) credentials. It never depends on a session, WebSocket or open UI.

## Data ownership (PostgreSQL / Supabase)

One database; **one schema and one login role per service** (`db/bootstrap.sql`, verification in `db/verify_isolation.sql`):
`identity`, `orchestration`, `integrations`, `ai`, `applications`. No cross-schema foreign keys, no cross-service table access, no
per-user schemas or roles. Details, ERD and the mapping from the earlier iteration: `docs/data-model.md`.

### Supabase

Only the PostgreSQL database is used (no Supabase Auth, Realtime, Storage or generated REST APIs). Run `db/bootstrap.sql` **once** as
the `postgres` role (it only creates roles/schemas; it never drops or truncates), use the direct or **session-pooler**
connection (not the transaction pooler: `SET search_path` and advisory locks are per-session), and put each service's role
password in its own `DATABASE_URL` (secret manager / compose override — never in git). Do not expose the schemas in the
PostgREST API settings. Nothing in this repository connects to a remote database on its own.

## Repository layout

```
proto/orchhub/...                 contracts (source of truth)
db/bootstrap.sql  db/verify_isolation.sql   schemas + roles + isolation check
docs/                             architecture, data model + ERD, events, MCP tools, GraphQL schema, e2e scenarios
backend/
  cmd/<service>/main.go           5 executables, each with its own Dockerfile
  internal/gen/...                generated protobuf/gRPC code
  internal/platform/...           shared infrastructure (config, runtime/health, pg, grpcx, kafkax, outbox, events)
  internal/services/<service>/... service code + migrations; may import ONLY platform, gen and itself (enforced by a test)
frontend/                         React UI -> gateway
docker-compose.yml                db, kafka, db-init, kafka-init, 5 services, frontend
```

## Out of scope for this iteration

Conversational AI / RAG (the AI Service is structured so it can host them), Gmail mark-as-read / `gmail.modify`, service-to-service
mTLS, Kafka schema registry, multi-replica partition strategy, JobCraft integration, calendar features, metrics/tracing exporters,
Kubernetes manifests.

## Kafka deployment notes

* Single-broker KRaft, 3 partitions, RF 1: a broker volume loss is survivable because PostgreSQL is authoritative and orchestration
  reconciles (`docs/events.md`). Broker data lives on the `kafkadata` volume. Note: older compose files left `log.dirs` in `/tmp`,
  so the first recreation of the broker with this compose starts with empty topics (recovered via `kafka-init` + reconcile).
* Kafka (`127.0.0.1:19092`), Postgres and the internal health/metrics ports are bound to localhost. **Before any public deployment**
  add: TLS and SASL on Kafka (listeners, clients and `kafka-init`), service-to-service authentication / mTLS for gRPC, authentication
  in front of `/metrics`, and network policies that keep these ports private. RF 1 / single broker offers no availability guarantee.
