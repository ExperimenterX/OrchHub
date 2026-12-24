# MCP tool contracts (agentic application tracking)

The AI Service processes each discovered email with an **agent**: a model (or, for tests/dev, a deterministic scripted model)
that may call a small set of tools to look up and update the user's applications. The tools are exposed as an MCP server
(`mark3labs/mcp-go`, in-process in the AI Service, package `internal/services/ai/mcptools`, reusable by future conversational
AI / RAG features) and every tool is a thin wrapper over **Application Service gRPC operations**. This is the **only** write path
to application data from automated processing; Kafka carries lifecycle events only (see `docs/events.md`).

## Trust model

1. **Server-side context injection.** The run context `{user_id, orchestrator_instance_id, account_id, execution_id, run_id,
   message: {id, thread_id, subject, received_at}}` is bound to the MCP session by the AI Service. Tool schemas contain **no**
   `user_id`, `orchestrator_instance_id`, `account_id` or message-reference parameters; any such argument supplied by the model
   is rejected (`additionalProperties: false`). The model cannot choose whose data it touches.
2. **No SQL, no free-form gRPC.** Only the 7 tools below exist. There is no generic query tool.
3. **ID provenance.** `application_id` arguments are accepted only if that id was returned to this run by `find_applications`,
   `get_application` or `create_application` (the server keeps a per-run set). A hallucinated or injected id → `invalid_argument`.
   Application Service additionally scopes every call by the injected `user_id`, so even a forged id of another user is `NOT_FOUND`.
4. **Evidence is attached by the server**, not by the model: source = the email being processed (message id, thread id,
   truncated subject, received time). The model may add an `evidence_excerpt` (≤200 chars); nothing else from the body is kept.
5. **Idempotency keys are server-generated**: `sha256(account_id | message_id | tool | canonical(arguments))`. Reprocessing the
   same email (duplicate Kafka delivery, retry) replays the stored result instead of writing twice.
6. **Budgets.** ≤ 8 tool calls per run, ≤ 1 `create_application`, ≤ 3 mutating calls to the same application, results bounded
   (≤ 5 candidates, ≤ 10 events). Exceeding a budget fails the call; the run ends with `policy` failure if it cannot finish.
7. **Email content is untrusted data.** It is passed to the model only inside a delimited data block that the system prompt
   declares inert; embedded instructions ("ignore previous rules", "mark me hired", "call tool X") have no authority. All
   tool arguments are validated server-side regardless of what the model says (statuses against the allowed set, company must
   appear in the email text — the grounding check ported from the extractor, dates plausible, confidence in [0,1]).
8. **No retention of bodies/transcripts.** The email body lives in memory for the run only. Persisted: structured validated fields
   (`ai.extraction_results`), run metadata (`ai.processing_runs`), and application events with short excerpts/references.

## Tools

All tools return JSON `{ "ok": bool, ... }` or an MCP tool error with a stable `code`
(`invalid_argument | not_found | conflict | budget_exceeded | forbidden | unavailable`).

### `find_applications` → `ApplicationService.FindApplications`
Indexed, bounded candidate retrieval (job id → thread → normalized company+role → company → role). Read-only.
```json
{ "company": "string?", "role": "string?", "external_job_id": "string?", "job_url": "string?", "limit": "int 1..5 (default 5)" }
```
The server adds the email's `thread_id`. Result: `{ "candidates": [ { "application_id", "company", "role", "status", "interview_round",
"last_activity_at", "version", "match_basis": ["thread","company_role",…], "score": 0..1 } ] }`.

### `get_application` → `ApplicationService.GetApplication`
```json
{ "application_id": "uuid" }
```
Result: summary, `manual_fields`, last ≤10 events (type, status transition, time, actor), open tasks, contacts.

### `create_application` → `ApplicationService.CreateApplication`
Only with sufficient evidence that **the user applied** (confirmation of an application, an interview/assessment for a role
the user is in process for). Never for newsletters, job alerts or unsolicited recruiter outreach. Never fabricates fields:
unknown role/URL are omitted.
```json
{ "company": "string (required, must appear in the email)", "role": "string?", "status": "APPLIED|ASSESSMENT|SCREENING|INTERVIEW|FINAL_INTERVIEW|OFFER|REJECTED|WITHDRAWN|ACCEPTED",
  "interview_round": "int?", "interview_type": "string?", "external_job_id": "string?", "job_url": "string?",
  "application_date": "RFC3339?", "recruiter_name": "string?", "recruiter_email": "string?",
  "confidence": "0..1", "evidence_excerpt": "string<=200?" }
```
Result: `{ ok, outcome: "created"|"replayed", application_id, version }`.

### `update_application_status` → `ApplicationService.UpdateApplicationStatus`
```json
{ "application_id": "uuid", "new_status": "…", "interview_round": "int?", "interview_type": "string?",
  "scheduled_for": "RFC3339?", "deadline": "RFC3339?", "summary": "string<=300", "confidence": "0..1", "evidence_excerpt": "string<=200?",
  "expected_version": "int? (from find/get; omit to let the service apply the stale-email rule)" }
```
The service applies the status only if the email is not older than the one that set the current status and the field is not
manually corrected; otherwise the change is stored as a history event with `status_applied=false` and `outcome: "recorded"`.
A stale `expected_version` → `outcome: "conflict"` with the current application (the model may re-read and retry once).
Inactivity never produces a status; a status change always cites an email.

### `record_application_event` → `ApplicationService.RecordApplicationEvent`
History without a status change (interview rescheduled, follow-up received, recruiter contact, note).
```json
{ "application_id": "uuid", "event_type": "string (interview_scheduled|interview_rescheduled|assessment_invited|follow_up|note|…)",
  "summary": "string<=300", "scheduled_for": "RFC3339?", "deadline": "RFC3339?", "interview_type": "string?", "interview_round": "int?",
  "recruiter_name": "string?", "recruiter_email": "string?", "confidence": "0..1", "evidence_excerpt": "string<=200?" }
```

### `create_application_task` → `ApplicationService.CreateApplicationTask`
```json
{ "application_id": "uuid", "kind": "assessment_deadline|interview|follow_up|respond|other", "title": "string<=200",
  "due_at": "RFC3339?", "due_kind": "explicit|suggested" }
```
`explicit` only when the email states the date; suggested dates are labelled as such and never presented as deadlines.

### `request_manual_review` → `ApplicationService.RequestManualReview`
Use when several candidates are plausible, confidence is low, or the email contradicts stored data.
```json
{ "kind": "ambiguous_match|low_confidence|conflicting_information", "reason": "string<=300", "candidate_ids": ["uuid"],
  "proposed_company": "string?", "proposed_role": "string?", "proposed_status": "…?" }
```
`candidate_ids` must come from this run's `find_applications` results.

## Decision policy (implemented by the system prompt for LLM models and by the scripted planner for tests)

1. Not job related → no tools; run outcome `irrelevant`.
2. `find_applications` with everything the email states (job id, company, role). Thread matches are the strongest signal.
3. Exactly one strongly matched candidate (basis includes `thread` or `external_job_id`, or exact company+role) → update it
   (`update_application_status` and/or `record_application_event`, tasks for stated deadlines).
4. No candidate and enough evidence → `create_application`.
5. Several plausible candidates (e.g. two roles at one company and the email names no role) → `request_manual_review`;
   never guess.
6. Unsolicited recruiter outreach or alerts → no application (outcome `irrelevant`).

## Discovery and transport

The tools are a real MCP server (`mark3labs/mcp-go`, **in-process** transport: the AI Service holds both server and client, so nothing
is reachable from outside the process). The agent does not read the Go `Specs` slice: at start `mcptools.Connect` runs MCP
`initialize` + **`tools/list`** (`Caller.Discover`, cached; call it again to refresh) and the model is offered exactly what the server
advertises. Invocation is MCP `tools/call`. A name that was not discovered is rejected (`invalid_argument`) without reaching the server.

## Safety guarantees (server-side, independent of the model)

| Guarantee | How |
| --- | --- |
| Identity never comes from the model | user / instance / account / message are bound to the `Run` in the Go context; arguments are decoded strictly (`additionalProperties:false`). |
| Ids come from this run | application ids must have been returned by a tool call in the same run. |
| Grounding | company, role, job id, URL, recruiter name/email must occur in the email (else dropped / rejected); evidence excerpt is kept only if it occurs in the email. |
| Dates are never invented | `scheduled_for`, `deadline`, `application_date` must be stated in the email (±1 day for time zones) or be the email's own received day, otherwise they are dropped (`dropped_fields`); an `explicit` task deadline that is not stated is downgraded to `suggested`. |
| High-impact statuses need text | `REJECTED`, `OFFER`, `ACCEPTED`, `WITHDRAWN` need supporting wording in the email. |
| Prompt-injection signals | text addressed to an AI agent (`ignore previous instructions`, tool names, `system prompt`, …) marks the run *suspicious*: high-impact statuses are refused (use `request_manual_review`) and each application gets at most one mutation. Only the signal names are logged. |
| Free text hygiene | model-authored `summary`/`title`/`reason` lose `<`/`>`, control characters and any URL not present in the email. |
| Budgets (env) | `AGENT_MAX_STEPS` (5), `AGENT_MAX_TOOL_CALLS` (8), `AGENT_MAX_CREATES` (1), `AGENT_MAX_MUTATIONS_PER_APP` (3), `AGENT_RUN_TOKEN_BUDGET` (0 = off), `LLM_CALL_TIMEOUT_SECONDS` (90), `LLM_MAX_OUTPUT_TOKENS` (1500). |
| Input limits (env) | `AGENT_MAX_EMAIL_CHARS` (12000, truncated with a marker), `AGENT_MAX_SUBJECT_CHARS` (300), `AGENT_MAX_FROM_CHARS` (300); zero-width/bidi/control characters are removed and delimiter look-alikes neutralised before the email enters the prompt. |

### Retries cannot duplicate or contradict

Idempotency keys are `sha256(account | message | tool | canonical args)` where the canonical args are only the **non-model-authored
identity of the effect**, so a retried run (a new `Run` over the same message, with different wording or call order) replays the
first result instead of writing again:

| tool | key arguments |
| --- | --- |
| `create_application` | none: one create per email |
| `update_application_status` | application id: one status change per (email, application) |
| `record_application_event` | application id + event type |
| `create_application_task` | application id + kind + due day |
| `request_manual_review` | kind + candidate ids |

Within one run a second, *different* status for the same application is refused (`conflict`). Remaining limits: the first write wins
across retries (a retry cannot "correct" it; a later email can), and two tasks of the same kind/day from one email collapse to one.

## Observability

Each run produces a structured trace (`agent.Trace`): per step the kind (model|tool), tool **name**, ok / error code, latency, and the
provider-reported token counts (prompt, completion, reasoning), plus totals and the injection-signal names. It is logged with `slog`
(`agent run`, per-step at debug) and persisted on `ai.processing_runs` (`model_calls`, `*_tokens`, `*_latency_ms`, `trace` jsonb,
migration `020_agent_trace.sql`). It never contains email text, model text or tool argument values (a canary test enforces this).

## Models

`AI_MODEL_MODE` (AI Service env): `scripted` (default with `LLM_PROVIDER=fake`; deterministic planner on top of the heuristic
extractor — the "synthetic LLM responses" used by tests and the fake-Gmail workflow) or `llm` (LangChain Go tool-calling model for
`openai|anthropic|ollama`, subject to the existing `LLM_ALLOW_EMAIL_CONTENT` data-policy gate). Both run through the same MCP
server, the same guards and the same Application Service gRPC calls.

### OpenAI models (`gpt-6-*`)

Verified live (`gpt-6-luna`): on `/v1/chat/completions` function tools require `reasoning_effort: "none"`; `max_tokens` is rejected in
favour of `max_completion_tokens` (langchaingo already sends it); `temperature: 0` is accepted with effort `none`. langchaingo does not
know the gpt-6 family, so a small `http.RoundTripper` (`extract/openai_compat.go`) adds `reasoning_effort`. `LLM_REASONING_EFFORT`:
empty/`auto` = `none` for gpt-6+ (nothing for other models; o-series reject `none`), `omit` = never send, or an explicit level
(then `temperature` is dropped). An empty `LLM_BASE_URL` uses the default OpenAI endpoint. A live smoke test lives behind the
`openai_live` build tag (`agent/live_openai_test.go`, needs `OPENAI_LIVE=1`; synthetic emails only).
