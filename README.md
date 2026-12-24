# OrchHub

General-purpose orchestration platform. The first orchestrator is **Job Application Tracking**: it reads job-related mail
from an authorized Gmail account (read-only), lets an AI agent look up and update your applications through a small set of
controlled tools, and keeps a searchable, paginated application dashboard up to date. Customer, Medical Bills and Financial
Bills tracking are listed as "coming soon".

OrchHub is a **distributed microservice application**: five independently runnable Go services (own executable, config,
health checks, Dockerfile and lifecycle) talking over gRPC + Protocol Buffers (synchronous) and Kafka (asynchronous events).
The browser talks only to the gateway (GraphQL + WebSocket). Design: [docs/architecture.md](docs/architecture.md).

| Doc | What |
|---|---|
| [docs/architecture.md](docs/architecture.md) | services, ownership, pipeline, security model |
| [docs/data-model.md](docs/data-model.md) | schemas, tables, ERD, mapping from the first iteration |
| [docs/events.md](docs/events.md) | Kafka event contracts (v1) |
| [docs/mcp-tools.md](docs/mcp-tools.md) | agent MCP tool contracts and trust model |
| [docs/graphql-schema.graphql](docs/graphql-schema.graphql) | the single frontend API |
| [docs/e2e-scenarios.md](docs/e2e-scenarios.md) | synthetic mailbox and expected outcomes |
| `proto/orchhub/**` | gRPC + event Protocol Buffers |
| `db/bootstrap.sql`, `db/verify_isolation.sql` | schemas, per-service roles, isolation check |

```
backend/cmd/<service>/         gateway · orchestration · email · ai · application   (one main + Dockerfile each)
backend/internal/services/     service code + migrations (may import only platform + gen + itself; enforced by a test)
backend/internal/platform/     shared infrastructure: runtime/health, config, pg, grpcx, kafkax, outbox/inbox
backend/internal/gen/          generated protobuf/gRPC code (make proto)
frontend/                      React + Vite + TS, React Router, Redux Toolkit, Apollo Client, TanStack Table, Tailwind, shadcn/ui
docker-compose.yml             Postgres, Kafka (KRaft), init jobs, 5 services, UI
```

## Run locally (no Google account or LLM key required)

```bash
docker compose up --build -d      # first build takes a few minutes
```

| What | URL / port |
|---|---|
| UI | http://localhost:15173 |
| Gateway (GraphQL/WS/auth) | http://localhost:18080 |
| Postgres | localhost:15544 (admin `orchhub`/`orchhub`; services use their own `svc_*` roles) |
| Kafka (from the host) | localhost:19092 |

1. Open http://localhost:15173 → **Dev sign in** with any email (Google sign-in needs real credentials, see below).
2. Pick **Job Application Tracking**. Connect the **dev mailbox** (fake Gmail), choose how much history to import
   (default: last 24 hours; use *Last 30 days* to see the full synthetic mailbox), and confirm. Nothing is imported before you confirm.
3. Watch synchronization progress, then use the dashboard: summary counts, searchable/sortable/filterable table, details drawer
   with the event history, deadlines, tasks, review queue, manual corrections, pause/resume/sync now.

Tracking continues in the background (scheduler in the orchestration service); the browser need not stay open.

## Real Google sign-in, Gmail and LLM

1. Google Cloud OAuth client (Web). Register **both** redirect URIs: `<PUBLIC_URL>/auth/google/callback` (sign-in, scopes
   `openid email profile`) and `<PUBLIC_URL>/auth/gmail/callback` (mailbox, scopes `openid email gmail.readonly`).
   Sign-in and mailbox access are separate consents. `gmail.modify` / mark-as-read is deliberately **not** implemented.
2. Set `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET`, `GMAIL_PROVIDER=google`, `TOKEN_ENC_KEY` (`openssl rand -base64 32`), `DEV_AUTH=false`
   (see `.env.example`).
3. Optional model: `AI_MODEL_MODE=llm`, `LLM_PROVIDER` (`openai|anthropic|ollama`), `LLM_MODEL`, `LLM_API_KEY`.
   **Mailbox content is only sent to openai/anthropic when `LLM_ALLOW_EMAIL_CONTENT=true`.** Review Google's API user-data
   policy and your provider's data terms first. The default `scripted` mode never leaves the machine.

## Supabase

Only the PostgreSQL database is used (no Supabase Auth/Realtime/Storage/REST). Run `db/bootstrap.sql` **once** as the `postgres` role
(it only creates roles/schemas, never drops or truncates):
`psql "$ADMIN_DATABASE_URL" -v ON_ERROR_STOP=1 -v gateway_pw=… -v orchestration_pw=… -v email_pw=… -v ai_pw=… -v application_pw=… -f db/bootstrap.sql`,
then give each service its own `DATABASE_URL` (direct or session-pooler connection, not the transaction pooler) through a compose override
or your secret manager. Each service applies its own versioned migrations at startup. Nothing in this repository connects to a
remote database on its own. Verify isolation with `db/verify_isolation.sql`.

## Develop and test

```bash
make proto      # regenerate gRPC/event code after editing proto/ (needs protoc + protoc-gen-go + protoc-gen-go-grpc)
docker run -d --name orchhub-testpg -e POSTGRES_USER=orchhub -e POSTGRES_PASSWORD=orchhub -e POSTGRES_DB=orchhub -p 15545:5432 postgres:16-alpine
cd backend  && TEST_DATABASE_URL='postgres://orchhub:orchhub@localhost:15545/orchhub?sslmode=disable' go test ./...
cd frontend && npm test && npm run typecheck && npm run build
```
Each DB test runs in its own throw-away schema; DB tests are skipped when `TEST_DATABASE_URL` is unset. Go ≥ 1.26 is required
(`export GOTOOLCHAIN=go1.26.12`). `internal/architecture` fails the build if a service imports another service. Frontend-only
development: `cd frontend && npm run dev` (proxies to `VITE_BACKEND_URL`, default `http://localhost:8080`; use `http://localhost:18080` with compose).
