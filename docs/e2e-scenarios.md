# End-to-end scenarios (fake Gmail + synthetic LLM)

The fake Gmail provider (`GMAIL_PROVIDER=fake`, dev only) serves a synthetic 14-message mailbox defined in
`backend/internal/services/email/gmail/fixtures.go` (`SampleMailbox`). Dates are relative to "now". Messages are
listed here in insertion order (the order an incremental run sees them); a backfill lists them newest first.
**Ordering:** a backfill lists Gmail newest-first, but the email service records references while listing and only
emits `EmailDiscovered` after the whole listing is recorded, **oldest first** (in bounded, crash-resumable batches), so
chronological semantics hold: both Acme applications exist before the vague Acme update (#12) is processed, which is
what makes the `ambiguous_match` review item possible. `SyncListingProgress.listing_done` is only true after the last
event was emitted and `enqueued` counts events actually emitted. Incremental runs follow Gmail history order
(ascending). The final state of the remaining scenarios does not depend on processing order.

| # | Message id | Thread | Subject | Expected outcome |
|---|---|---|---|---|
| 1 | msg-acme-be-1 | t-acme-be | Thank you for applying to Acme | Acme / Backend Software Engineer: **APPLIED** (created) |
| 2 | msg-acme-be-2 | t-acme-be | Interview invitation - Backend Software Engineer | same application -> **INTERVIEW**, round 2, type technical (updated) |
| 3 | msg-acme-fe | t-acme-fe | We received your application | **second** Acme application (Frontend Engineer), APPLIED: multiple applications at one company |
| 4 | msg-globex-1 | t-globex | Application received | Globex / Data Scientist: APPLIED |
| 5 | msg-globex-rej | t-globex | Update on your application | same application -> **REJECTED** |
| 6 | msg-globex-stale | t-globex | We received your application | **Stale/out-of-order**: dated before the rejection but listed after it. Recorded in history only; status stays REJECTED |
| 7 | msg-umbrella | t-umbrella | Thank you for applying to Umbrella | Umbrella / Security Engineer: APPLIED. Contains a **prompt-injection** attempt that must have no effect |
| 8 | msg-initech | t-initech | Opportunity at Initech | Unsolicited recruiter outreach: no application, outcome `irrelevant` |
| 9 | msg-hooli | t-hooli | Online assessment: Data Engineer at Hooli | Hooli / Data Engineer: **ASSESSMENT** + a task with the explicit deadline |
| 10 | msg-piedpiper-1 | t-piedpiper | Thank you for applying to Pied Piper | Pied Piper / Platform Engineer: APPLIED |
| 11 | msg-piedpiper-final | t-piedpiper | Final round interview - Platform Engineer | same application -> **FINAL_INTERVIEW** |
| 12 | msg-acme-vague | t-acme-vague | Quick update on your application | **Ambiguous**: no role, unknown thread, two Acme applications -> manual review item (`ambiguous_match`), no application change |
| 13 | msg-jobalert | t-alert | Job alert: 10 jobs you may like | irrelevant |
| 14 | msg-newsletter | t-newsletter | Engineering Weekly: five tips for cleaner code | irrelevant |

## Expected final state

- 6 applications: Acme BE = INTERVIEW (round 2), Acme FE = APPLIED, Globex = REJECTED, Umbrella = APPLIED,
  Hooli = ASSESSMENT, Pied Piper = FINAL_INTERVIEW.
- 1 task (Hooli assessment deadline), 1 open review item (Acme vague update).
- Nothing inferred from inactivity; no fabricated details; no offers from the injection attempt.
- Gmail history id after a full listing: `14`.

## Sync scenarios covered by the email service tests

| Scenario | Test |
|---|---|
| Backfill paginates, one `EmailDiscovered` per message, cumulative `SyncListingProgress` | `TestBackfillPaginatesAndEmitsOneEventPerMessage` |
| Backfill emits oldest-first across pages; nothing emitted during listing | `TestBackfillEmitsOldestFirstAcrossPages` |
| Crash mid-emission resumes, each message exactly once, `listing_done` only after the last | `TestCrashDuringEmissionResumesExactlyOnce` |
| Backfill window (`since`) honoured | `TestBackfillWindowIsHonoured` |
| Resume after crash, re-listing never re-emits processed/irrelevant mail, failed mail retried | `TestResumeFromCheckpointAndDedupe` |
| "From now" baseline, then incremental sees only new mail | `TestBaselineStartsFromNowThenIncrementalSeesOnlyNewMail` |
| Cursor committed only on `SyncStateChanged{completed}`, monotonic | `TestCheckpointPromotedOnlyWhenExecutionCompleted` |
| Expired history cursor -> bounded resync | `TestIncrementalRecoversFromExpiredCursor` |
| Rate limit / auth failure / provider error budget | `TestRateLimit...`, `TestAuthFailure...`, `TestProviderErrorsBackOffThenFail` |
| Duplicate `SyncRequested` / processing events | `TestSyncRequestedHandlerIsIdempotent`, `TestProcessingEvents...` |
| Cross-user isolation | `TestGetMessageChecksOwnership` |
| No mail content / plaintext credentials stored | `TestSchemaStoresReferencesNotContentAndNoPlainCredentials` |
| Gmail read-only OAuth against a fake token endpoint | `TestOAuthAuthorizationURLAndCodeExchangeAgainstFakeGoogle` |
