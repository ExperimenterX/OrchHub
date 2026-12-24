package email

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/idtoken/idtokentest"
	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/email/crypto"
	"orchhub/internal/services/email/gmail"
)

const mailboxN = gmail.SampleMailboxSize

type fixture struct {
	t    *testing.T
	s    *Service
	pool *pgxpool.Pool
	ff   *gmail.FakeFactory
	user uuid.UUID
	inst uuid.UUID
	acc  accountRow
	ctx  context.Context
	logs *bytes.Buffer
}

func newFixture(t *testing.T, provider string) *fixture {
	return newFixtureCfg(t, provider, nil)
}

func newFixtureCfg(t *testing.T, provider string, mut func(*Config)) *fixture {
	t.Helper()
	pool := pgtest.Pool(t, migrationsFS, "migrations")
	ctx := context.Background()
	box, err := crypto.New(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	ff := gmail.NewFakeFactory()
	ff.Seed = func(string) []gmail.Message { return gmail.SampleMailbox(time.Now()) }
	idp = idtokentest.New(t)
	cfg := Config{GmailProvider: provider, GoogleClientID: testClientID, GoogleClientSecret: "secret", PublicURL: "http://localhost", GoogleJWKSURL: idp.URL()}
	if mut != nil {
		mut(&cfg)
	}
	logs := &bytes.Buffer{}
	s, err := New(ctx, cfg, pool, box, ff, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, s: s, pool: pool, ff: ff, user: uuid.New(), inst: uuid.New(), ctx: ctx, logs: logs}
	f.acc, err = s.saveAccount(ctx, f.user, "me@example.com", tokens{})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// request creates a run through the same code path the Kafka handler uses.
func (f *fixture) request(kind string, batch int, since *time.Time) uuid.UUID {
	f.t.Helper()
	id := uuid.New()
	req := &eventsv1.SyncRequested{ExecutionId: id.String(), InstanceId: f.inst.String(), AccountId: f.acc.id.String(),
		Kind: kind, BatchSize: int32(batch)}
	if since == nil && kind == "backfill" { // an unbounded backfill is bounded to 30d by the service; reach the whole fixture
		w := time.Now().AddDate(-1, 0, 0)
		since = &w
	}
	if since != nil {
		req.Since = timestamppb.New(*since)
	}
	if err := createRun(f.ctx, f.pool, f.user, req, "corr-1"); err != nil {
		f.t.Fatal(err)
	}
	return id
}

// runOnce claims and executes due runs synchronously.
func (f *fixture) runOnce() {
	f.t.Helper()
	ids, err := f.s.claim(f.ctx, 10)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, id := range ids {
		f.s.execute(f.ctx, id)
	}
}

func (f *fixture) outbox() []*eventsv1.Envelope {
	f.t.Helper()
	rows, err := f.pool.Query(f.ctx, `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventsv1.Envelope
	for rows.Next() {
		var b []byte
		rows.Scan(&b)
		var e eventsv1.Envelope
		if err := proto.Unmarshal(b, &e); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, &e)
	}
	return out
}

func outboxOf[T proto.Message](f *fixture) []T {
	var out []T
	for _, e := range f.outbox() {
		if p, ok := events.Payload(e).(T); ok {
			out = append(out, p)
		}
	}
	return out
}

func (f *fixture) runStatus(id uuid.UUID) string {
	var st string
	if err := f.pool.QueryRow(f.ctx, `SELECT status FROM sync_runs WHERE execution_id=$1`, id).Scan(&st); err != nil {
		f.t.Fatal(err)
	}
	return st
}

func (f *fixture) count(q string, args ...any) int {
	var n int
	if err := f.pool.QueryRow(f.ctx, q, args...).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f *fixture) checkpoint() (hist string, ok bool) {
	err := f.pool.QueryRow(f.ctx, `SELECT history_id FROM sync_checkpoints WHERE account_id=$1 AND instance_id=$2`, f.acc.id, f.inst).Scan(&hist)
	return hist, err == nil
}

func (f *fixture) deliver(p proto.Message) {
	f.t.Helper()
	if err := f.s.HandleEvent(f.ctx, envelope(f.t, f.user, p)); err != nil {
		f.t.Fatal(err)
	}
}

// executionState reports the orchestration's SyncStateChanged for an execution.
func (f *fixture) executionState(id uuid.UUID, st string) {
	f.t.Helper()
	if st == "completed" {
		// the orchestrator only completes an execution after every message was settled by the AI Service
		if _, err := f.pool.Exec(f.ctx, `UPDATE email_references SET status='processed' WHERE last_execution_id=$1 AND status='pending'`, id); err != nil {
			f.t.Fatal(err)
		}
	}
	f.deliver(&eventsv1.SyncStateChanged{ExecutionId: id.String(), InstanceId: f.inst.String(), Status: st})
}

func envelope(t *testing.T, user uuid.UUID, p proto.Message) *eventsv1.Envelope {
	e, err := events.New("test", user.String(), "corr", p)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestBackfillPaginatesAndEmitsOneEventPerMessage(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 5, nil) // 14 sample messages -> pages of 5,5,4
	f.runOnce()

	if st := f.runStatus(id); st != "completed" {
		t.Fatalf("status %s", st)
	}
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	if len(disc) != mailboxN {
		t.Fatalf("want %d EmailDiscovered, got %d", mailboxN, len(disc))
	}
	seen := map[string]bool{}
	for _, d := range disc {
		if d.Prefilter || d.ExecutionId != id.String() || d.InstanceId != f.inst.String() || d.AccountEmail != "me@example.com" {
			t.Fatalf("bad event %+v", d)
		}
		seen[d.MessageId] = true
	}
	if len(seen) != mailboxN {
		t.Fatal("duplicate message events")
	}
	prog := outboxOf[*eventsv1.SyncListingProgress](f)
	// 3 listing pages (5,5,4 discovered, nothing emitted yet) + 3 emission batches (5,5,4 emitted)
	if len(prog) != 6 {
		t.Fatalf("want 6 progress snapshots, got %d", len(prog))
	}
	last := prog[5]
	if !last.ListingDone || last.Discovered != mailboxN || last.Enqueued != mailboxN || last.NewHistoryId != fmt.Sprint(mailboxN) || prog[0].ListingDone || prog[0].Discovered != 5 || prog[0].Enqueued != 0 {
		t.Fatalf("cumulative snapshots wrong: %+v / %+v", prog[0], last)
	}
	for i, wantEnq := range []int32{0, 0, 0, 5, 10, 14} {
		if prog[i].Enqueued != wantEnq || prog[i].ListingDone != (i == 5) {
			t.Fatalf("snapshot %d: enqueued=%d done=%v", i, prog[i].Enqueued, prog[i].ListingDone)
		}
	}
	if f.count(`SELECT count(*) FROM email_references WHERE status='pending'`) != mailboxN {
		t.Fatal("email_references rows missing")
	}
	// envelope context: correlation id, user, orchestrator instance and execution travel with the events
	for _, e := range f.outbox() {
		if e.Type == "AccountStatusChanged" { // from the fixture's account setup
			continue
		}
		if e.CorrelationId != "corr-1" || e.UserId != f.user.String() || e.Producer != "email" || e.SchemaVersion != 1 ||
			e.OrchestratorInstanceId != f.inst.String() || e.ExecutionId != id.String() {
			t.Fatalf("envelope %+v", e)
		}
	}
}

func TestBackfillWindowIsHonoured(t *testing.T) {
	f := newFixture(t, "fake")
	since := time.Now().Add(-7 * 24 * time.Hour)
	f.request("backfill", 50, &since)
	f.runOnce()
	got := map[string]bool{}
	for _, d := range outboxOf[*eventsv1.EmailDiscovered](f) {
		got[d.MessageId] = true
	}
	// within the last 7 days: umbrella(5d) hooli(6d) piedpiper-final(4d) acme-vague(1d) jobalert(2d) newsletter(3d)
	want := []string{"msg-umbrella", "msg-hooli", "msg-piedpiper-final", "msg-acme-vague", "msg-jobalert", "msg-newsletter"}
	if len(got) != len(want) {
		t.Fatalf("7d window: got %v", got)
	}
	for _, w := range want {
		if !got[w] {
			t.Fatalf("7d window misses %s: %v", w, got)
		}
	}
	// last ~30 hours: only the vague Acme update (1 day old)
	f2 := newFixture(t, "fake")
	s2 := time.Now().Add(-30 * time.Hour)
	f2.request("backfill", 50, &s2)
	f2.runOnce()
	if d := outboxOf[*eventsv1.EmailDiscovered](f2); len(d) != 1 || d[0].MessageId != "msg-acme-vague" {
		t.Fatalf("24h-ish window: %+v", d)
	}
}

func TestResumeFromCheckpointAndDedupe(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 5, nil)
	// simulate a crash after the first page: checkpoint = fake's page token "5"
	if _, err := f.pool.Exec(f.ctx, `UPDATE sync_runs SET page_token='5', discovered=5, enqueued=5 WHERE execution_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	f.runOnce()
	if n := len(outboxOf[*eventsv1.EmailDiscovered](f)); n != mailboxN-5 {
		t.Fatalf("resume must list only the remaining %d, got %d", mailboxN-5, n)
	}
	last := outboxOf[*eventsv1.SyncListingProgress](f)
	if l := last[len(last)-1]; !l.ListingDone || l.Discovered != mailboxN || l.Enqueued != mailboxN {
		t.Fatalf("%+v", l)
	}

	// a second run skips processed/irrelevant mail and retries failed mail: re-listing never re-emits processed mail
	set := func(m, st string) { // upsert: the "lost" first page may not have been recorded
		f.pool.Exec(f.ctx, `INSERT INTO email_references(id,user_id,account_id,provider_message_id,status,error) VALUES($1,$2,$3,$4,$5,'x')
			ON CONFLICT (account_id, provider_message_id) DO UPDATE SET status=$5`, uuid.New(), f.user, f.acc.id, m, st)
	}
	set("msg-acme-be-1", "processed")
	set("msg-acme-be-2", "processed")
	set("msg-newsletter", "irrelevant")
	set("msg-initech", "failed")
	before := len(outboxOf[*eventsv1.EmailDiscovered](f))
	f.request("backfill", 50, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)[before:]
	if len(disc) != mailboxN-3 { // 3 settled; msg-initech (failed) is retried
		t.Fatalf("want %d re-emitted, got %d", mailboxN-3, len(disc))
	}
	for _, d := range disc {
		if d.MessageId == "msg-acme-be-1" || d.MessageId == "msg-newsletter" {
			t.Fatalf("settled mail re-emitted: %s", d.MessageId)
		}
	}
	p := outboxOf[*eventsv1.SyncListingProgress](f)
	if l := p[len(p)-1]; l.Duplicates != 3 || l.Enqueued != mailboxN-3 || l.Discovered != mailboxN {
		t.Fatalf("%+v", l)
	}
	if f.count(`SELECT count(*) FROM email_references WHERE provider_message_id='msg-initech' AND status='pending' AND error IS NULL`) != 1 {
		t.Fatal("failed email must go back to pending")
	}
}

func TestBaselineStartsFromNowThenIncrementalSeesOnlyNewMail(t *testing.T) {
	f := newFixture(t, "fake")
	base := f.request("baseline", 25, nil)
	f.runOnce()
	if f.runStatus(base) != "completed" {
		t.Fatal(f.runStatus(base))
	}
	if n := len(outboxOf[*eventsv1.EmailDiscovered](f)); n != 0 {
		t.Fatalf("baseline must discover nothing, got %d", n)
	}
	prog := outboxOf[*eventsv1.SyncListingProgress](f)
	if len(prog) != 1 || !prog[0].ListingDone || prog[0].Discovered != 0 || prog[0].NewHistoryId != fmt.Sprint(mailboxN) {
		t.Fatalf("baseline snapshot: %+v", prog)
	}
	if _, ok := f.checkpoint(); ok {
		t.Fatal("the cursor must not be committed before the execution completes")
	}
	f.executionState(base, "completed")
	if h, ok := f.checkpoint(); !ok || h != fmt.Sprint(mailboxN) {
		t.Fatalf("checkpoint after completion: %q %v", h, ok)
	}

	// new mail arrives after the baseline -> the next incremental run lists exactly that
	f.ff.Deliver(f.acc.id, "me@example.com", gmail.Message{ID: "new-1", ThreadID: "tn", InternalDate: time.Now(), From: "x@y.com", Subject: "Interview next steps"})
	inc := f.request("incremental", 25, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	if len(disc) != 1 || disc[0].MessageId != "new-1" || !disc[0].Prefilter || disc[0].ExecutionId != inc.String() {
		t.Fatalf("%+v", disc)
	}
	f.executionState(inc, "completed")
	if h, _ := f.checkpoint(); h != fmt.Sprint(mailboxN+1) {
		t.Fatalf("checkpoint must advance: %s", h)
	}
	// nothing new -> an empty incremental run
	f.request("manual", 25, nil)
	f.runOnce()
	if n := len(outboxOf[*eventsv1.EmailDiscovered](f)); n != 1 {
		t.Fatalf("no new mail must emit nothing, total %d", n)
	}
}

func TestCheckpointPromotedOnlyWhenExecutionCompleted(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	f.runOnce()
	// progress / failed / cancelled states never advance the cursor
	for _, st := range []string{"running", "failed", "cancelled"} {
		f.executionState(id, st)
		if _, ok := f.checkpoint(); ok {
			t.Fatalf("state %q must not promote the cursor", st)
		}
	}
	if f.count(`SELECT count(*) FROM inbox`) != 0 {
		t.Fatal("progress snapshots must not be recorded in the inbox (they flood it)")
	}
	f.executionState(id, "completed")
	f.executionState(id, "completed") // same logical event again (new event id): promotion is idempotent
	if h, ok := f.checkpoint(); !ok || h != fmt.Sprint(mailboxN) {
		t.Fatalf("%q %v", h, ok)
	}
	// an older cursor never replaces a newer one
	if _, err := f.pool.Exec(f.ctx, `UPDATE sync_checkpoints SET history_id='99'`); err != nil {
		t.Fatal(err)
	}
	f.executionState(id, "completed")
	if h, _ := f.checkpoint(); h != "99" {
		t.Fatalf("cursor moved backwards: %s", h)
	}
	// a run that FAILED (auth) never promotes, even if a completed state arrives for it
	f2 := newFixture(t, "fake")
	f2.ff.Box(f2.acc.id, "me@example.com").FailAuth = true
	bad := f2.request("backfill", 50, nil)
	f2.runOnce()
	f2.executionState(bad, "completed")
	if _, ok := f2.checkpoint(); ok {
		t.Fatal("a failed run must not advance the cursor")
	}
	// someone else's execution id is ignored
	f2.deliver(&eventsv1.SyncStateChanged{ExecutionId: uuid.NewString(), Status: "completed"})
}

func TestIncrementalWithoutCheckpointFallsBackToBoundedBackfill(t *testing.T) {
	f := newFixture(t, "fake")
	f.request("incremental", 50, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	// bounded to the last 30 days: the 40 and 60 day old messages (and the 30 day boundary one) are not listed
	if len(disc) != mailboxN-2 {
		t.Fatalf("want %d, got %d", mailboxN-2, len(disc))
	}
	for _, d := range disc {
		if d.MessageId == "msg-globex-1" || d.MessageId == "msg-acme-be-1" {
			t.Fatalf("outside the bound: %s", d.MessageId)
		}
		if d.Prefilter {
			t.Fatal("a backfill-style run must not prefilter")
		}
	}
}

func TestIncrementalRecoversFromExpiredCursor(t *testing.T) {
	f := newFixture(t, "fake")
	f.pool.Exec(f.ctx, `INSERT INTO sync_checkpoints(id,user_id,account_id,instance_id,history_id) VALUES($1,$2,$3,$4,'1')`, uuid.New(), f.user, f.acc.id, f.inst)
	f.ff.Box(f.acc.id, "me@example.com") // seed the mailbox
	f.ff.Box(f.acc.id, "me@example.com").ExpireHistory()
	rec := f.request("incremental", 50, nil)
	f.runOnce()
	if f.runStatus(rec) != "completed" {
		t.Fatal(f.runStatus(rec))
	}
	var kind string
	f.pool.QueryRow(f.ctx, `SELECT kind FROM sync_runs WHERE execution_id=$1`, rec).Scan(&kind)
	if kind != "resync" {
		t.Fatalf("expired cursor must switch the run to a bounded resync, kind=%s", kind)
	}
	if n := len(outboxOf[*eventsv1.EmailDiscovered](f)); n != mailboxN-2 {
		t.Fatalf("recovery backfill listed %d", n)
	}
}

func TestRateLimitKeepsCheckpointAndRetries(t *testing.T) {
	f := newFixture(t, "fake")
	f.ff.Box(f.acc.id, "me@example.com").RateLimitN = 1
	id := f.request("backfill", 50, nil)
	f.runOnce()
	if st := f.runStatus(id); st != "running" {
		t.Fatalf("a rate-limited run stays active, got %s", st)
	}
	if f.count(`SELECT provider_errors FROM sync_runs WHERE execution_id=$1`, id) != 1 {
		t.Fatal("provider error not counted")
	}
	time.Sleep(20 * time.Millisecond) // fake RetryAfter = 1ms
	f.runOnce()
	if f.runStatus(id) != "completed" || len(outboxOf[*eventsv1.EmailDiscovered](f)) != mailboxN {
		t.Fatal("run should complete after the delay")
	}
	p := outboxOf[*eventsv1.SyncListingProgress](f)
	if p[len(p)-1].ProviderErrors != 1 {
		t.Fatal("provider_errors must be reported")
	}
}

func TestAuthFailureFailsRunAndExpiresAccount(t *testing.T) {
	f := newFixture(t, "fake")
	f.ff.Box(f.acc.id, "me@example.com").FailAuth = true
	id := f.request("backfill", 50, nil)
	f.runOnce()
	if f.runStatus(id) != "failed" {
		t.Fatal(f.runStatus(id))
	}
	sf := outboxOf[*eventsv1.SyncFailed](f)
	if len(sf) != 1 || !sf[0].ReauthRequired || sf[0].ExecutionId != id.String() || sf[0].InstanceId != f.inst.String() {
		t.Fatalf("%+v", sf)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM connected_accounts WHERE id=$1`, f.acc.id).Scan(&st)
	if st != "expired" {
		t.Fatal(st)
	}
	var sawExpired bool
	for _, a := range outboxOf[*eventsv1.AccountStatusChanged](f) {
		sawExpired = sawExpired || a.Status == "expired"
	}
	if !sawExpired {
		t.Fatal("AccountStatusChanged{expired} missing")
	}
	g := &GRPCServer{S: f.s}
	acc, err := g.GetAccount(f.ctx, &emailv1.GetAccountRequest{UserId: f.user.String(), AccountId: f.acc.id.String()})
	if err != nil || !acc.NeedsReauth {
		t.Fatalf("expired accounts need reauthorization: %+v %v", acc, err)
	}
}

func TestProviderErrorsBackOffThenFail(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 50, nil)
	// a persistent non-auth failure: close to the attempt budget, the next error fails the run
	f.pool.Exec(f.ctx, `UPDATE sync_runs SET attempts=$2 WHERE execution_id=$1`, id, maxProviderAttempts-1)
	r, _ := scanRun(f.pool.QueryRow(f.ctx, `SELECT `+runCols+` FROM sync_runs WHERE execution_id=$1`, id))
	f.s.handleErr(f.ctx, r, &gmail.ProviderError{Status: 503, Msg: "boom"}, f.s.log)
	if f.runStatus(id) != "failed" {
		t.Fatal(f.runStatus(id))
	}
	if sf := outboxOf[*eventsv1.SyncFailed](f); len(sf) != 1 || sf[0].ReauthRequired {
		t.Fatalf("%+v", sf)
	}
}

func TestPauseStopsAtCheckpointAndRequestResumes(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 5, nil)
	if err := f.s.control(f.ctx, f.pool, f.user, &eventsv1.SyncControlRequested{ExecutionId: id.String(), Action: "pause"}); err != nil {
		t.Fatal(err)
	}
	f.runOnce()
	if f.runStatus(id) != "paused" || len(outboxOf[*eventsv1.EmailDiscovered](f)) != 0 {
		t.Fatal("a paused run must not list or emit")
	}
	// re-delivered SyncRequested for the same execution resumes it
	if err := createRun(f.ctx, f.pool, f.user, &eventsv1.SyncRequested{ExecutionId: id.String(), InstanceId: f.inst.String(), AccountId: f.acc.id.String(), Kind: "backfill"}, "c"); err != nil {
		t.Fatal(err)
	}
	f.runOnce()
	if f.runStatus(id) != "completed" || len(outboxOf[*eventsv1.EmailDiscovered](f)) != mailboxN {
		t.Fatal("resumed run should complete")
	}
	// cancelled runs are terminal: a later pause must not change them; another user cannot control it
	id2 := f.request("manual", 5, nil)
	other := uuid.New()
	f.s.control(f.ctx, f.pool, other, &eventsv1.SyncControlRequested{ExecutionId: id2.String(), Action: "cancel"})
	if f.runStatus(id2) == "cancelled" {
		t.Fatal("another user's control event must not affect the run")
	}
	f.s.control(f.ctx, f.pool, f.user, &eventsv1.SyncControlRequested{ExecutionId: id2.String(), Action: "cancel"})
	f.s.control(f.ctx, f.pool, f.user, &eventsv1.SyncControlRequested{ExecutionId: id2.String(), Action: "pause"})
	if f.runStatus(id2) != "cancelled" {
		t.Fatal("a cancelled run must stay cancelled")
	}
}

func TestGetMessageChecksOwnership(t *testing.T) {
	f := newFixture(t, "fake")
	g := &GRPCServer{S: f.s}
	ok, err := g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: f.user.String(), AccountId: f.acc.id.String(), MessageId: "msg-acme-be-1"})
	if err != nil || ok.Message.Subject != "Thank you for applying to Acme" || ok.Message.Body == "" || ok.Message.InternalDate == nil {
		t.Fatalf("%+v %v", ok, err)
	}
	_, err = g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: uuid.NewString(), AccountId: f.acc.id.String(), MessageId: "msg-acme-be-1"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("another user's account must be NotFound, got %v", err)
	}
	// ...and an account of user B cannot be used to read user A's mailbox by guessing ids either
	b := uuid.New()
	accB, _ := f.s.saveAccount(f.ctx, b, "b@example.com", tokens{})
	_, err = g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: b.String(), AccountId: f.acc.id.String(), MessageId: "msg-acme-be-1"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("cross-user account id must be NotFound, got %v", err)
	}
	if _, err := g.GetAccount(f.ctx, &emailv1.GetAccountRequest{UserId: b.String(), AccountId: f.acc.id.String()}); status.Code(err) != codes.NotFound {
		t.Fatal("GetAccount must be user scoped")
	}
	if l, _ := g.ListAccounts(f.ctx, &emailv1.ListAccountsRequest{UserId: b.String()}); len(l.Accounts) != 1 || l.Accounts[0].Id != accB.id.String() {
		t.Fatalf("ListAccounts leaks accounts: %+v", l)
	}
	_, err = g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: f.user.String(), AccountId: f.acc.id.String(), MessageId: "nope"})
	if status.Code(err) != codes.NotFound {
		t.Fatal(err)
	}
	_, err = g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: "x", AccountId: f.acc.id.String(), MessageId: "msg-acme-be-1"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	f.ff.Box(f.acc.id, "me@example.com").FailAuth = true
	_, err = g.GetMessage(f.ctx, &emailv1.GetMessageRequest{UserId: f.user.String(), AccountId: f.acc.id.String(), MessageId: "msg-acme-be-1"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM connected_accounts WHERE id=$1`, f.acc.id).Scan(&st)
	if st != "expired" {
		t.Fatal("auth failure must expire the account")
	}
}

// idp is the fake Google signing the consent ID tokens (set per fixture; the service verifies them against its JWKS).
var idp *idtokentest.Provider

const testClientID = "id.apps.example"

func idTokenClaims(email string, verified bool) map[string]any {
	return map[string]any{"iss": "https://accounts.google.com", "aud": testClientID, "sub": "sub-" + email,
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "email": email, "email_verified": verified}
}

func idToken(email string, verified bool) string { return idp.Sign(idTokenClaims(email, verified)) }

func googleToken(access, refresh, scope, email string, verified bool) *oauth2.Token {
	t := &oauth2.Token{AccessToken: access, RefreshToken: refresh, Expiry: time.Now().Add(time.Hour)}
	return t.WithExtra(map[string]any{"scope": scope, "id_token": idToken(email, verified)})
}

const fullScope = "openid email https://www.googleapis.com/auth/gmail.readonly"

func TestOAuthGrantExchangeAndSave(t *testing.T) {
	f := newFixture(t, "google")
	user := uuid.New()

	res, err := f.s.grantFromToken(f.ctx, googleToken("ACCESS-1", "REFRESH-1", fullScope, "Jo@Example.com", true))
	if err != nil || !res.RequiredScopesGranted || res.Email != "jo@example.com" || res.GrantId == "" {
		t.Fatalf("%+v %v", res, err)
	}
	var raw []byte
	f.pool.QueryRow(f.ctx, `SELECT enc_access FROM oauth_grants WHERE id=$1`, res.GrantId).Scan(&raw)
	if len(raw) == 0 || string(raw) == "ACCESS-1" {
		t.Fatal("grant tokens must be stored encrypted")
	}

	g := &GRPCServer{S: f.s}
	acc, err := g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res.GrantId})
	if err != nil || acc.Email != "jo@example.com" || acc.Status != "active" || !acc.ReadOnly || acc.NeedsReauth {
		t.Fatalf("%+v %v", acc, err)
	}
	if _, err := g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res.GrantId}); status.Code(err) != codes.NotFound {
		t.Fatal("a grant can be redeemed only once")
	}
	var encA, encR []byte
	f.pool.QueryRow(f.ctx, `SELECT enc_access, enc_refresh FROM oauth_credentials WHERE account_id=$1`, acc.Id).Scan(&encA, &encR)
	if a, _ := f.s.box.Open(encA); string(a) != "ACCESS-1" {
		t.Fatal("access token round trip")
	}
	if strings.Contains(string(encA), "ACCESS-1") || strings.Contains(string(encR), "REFRESH-1") {
		t.Fatal("credentials must be ciphertext")
	}

	// re-authorising without a refresh token keeps the stored one
	res2, _ := f.s.grantFromToken(f.ctx, googleToken("ACCESS-2", "", fullScope, "jo@example.com", true))
	if _, err := g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res2.GrantId}); err != nil {
		t.Fatal(err)
	}
	f.pool.QueryRow(f.ctx, `SELECT enc_refresh FROM oauth_credentials WHERE account_id=$1`, acc.Id).Scan(&encR)
	if r, err := f.s.box.Open(encR); err != nil || string(r) != "REFRESH-1" {
		t.Fatalf("refresh token must be kept: %v", err)
	}

	// missing gmail.readonly -> no grant; unverified email -> error
	r3, err := f.s.grantFromToken(f.ctx, googleToken("a", "r", "openid email", "jo@example.com", true))
	if err != nil || r3.RequiredScopesGranted || r3.GrantId != "" {
		t.Fatalf("%+v %v", r3, err)
	}
	if _, err := f.s.grantFromToken(f.ctx, googleToken("a", "r", fullScope, "jo@example.com", false)); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	// an expired grant cannot be redeemed
	res4, _ := f.s.grantFromToken(f.ctx, googleToken("a", "r", fullScope, "k@example.com", true))
	f.pool.Exec(f.ctx, `UPDATE oauth_grants SET expires_at=now()-interval '1 minute' WHERE id=$1`, res4.GrantId)
	if _, err := g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res4.GrantId}); status.Code(err) != codes.NotFound {
		t.Fatal(err)
	}
	// dev accounts are fake-provider only
	if _, err := g.ConnectDevAccount(f.ctx, &emailv1.ConnectDevAccountRequest{UserId: user.String(), Email: "a@b.c"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	pc, _ := g.GetProviderConfig(f.ctx, nil)
	if pc.Provider != "google" || !pc.OauthConfigured || pc.DevAccountsEnabled {
		t.Fatalf("%+v", pc)
	}
	// the secrets never reached the logs
	for _, secret := range []string{"ACCESS-1", "REFRESH-1", "ACCESS-2"} {
		if strings.Contains(f.logs.String(), secret) {
			t.Fatalf("token %s leaked into logs", secret)
		}
	}
}

// The full code-exchange path against a fake Google token endpoint, plus the shape of the consent URL.
func TestOAuthAuthorizationURLAndCodeExchangeAgainstFakeGoogle(t *testing.T) {
	var gotForm string
	google := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		gotForm = r.Form.Encode()
		if r.Form.Get("code") != "good-code" {
			http.Error(w, `{"error":"invalid_grant"}`, 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"access_token": "ACCESS-X", "refresh_token": "REFRESH-X", "token_type": "Bearer",
			"expires_in": 3600, "scope": fullScope, "id_token": idToken("Who@Example.com", true)})
	}))
	defer google.Close()
	f := newFixtureCfg(t, "google", func(c *Config) {
		c.GoogleAuthURL = google.URL + "/auth"
		c.GoogleTokenURL = google.URL + "/token"
		c.PublicURL = "https://orchhub.example/"
	})
	g := &GRPCServer{S: f.s}

	u, err := g.GetAuthorizationURL(f.ctx, &emailv1.GetAuthorizationURLRequest{State: "st-1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{google.URL + "/auth?", "state=st-1", "access_type=offline", "prompt=consent", "include_granted_scopes=false",
		"gmail.readonly", "redirect_uri=https%3A%2F%2Forchhub.example%2Fauth%2Fgmail%2Fcallback"} {
		if !strings.Contains(u.Url, want) {
			t.Errorf("authorization URL misses %q: %s", want, u.Url)
		}
	}
	for _, bad := range []string{"gmail.modify", "gmail.compose", "gmail.send", "mail.google.com", "profile"} {
		if strings.Contains(u.Url, bad) {
			t.Errorf("authorization URL must be read-only, found %q", bad)
		}
	}

	if _, err := g.ExchangeAuthorizationCode(f.ctx, &emailv1.ExchangeAuthorizationCodeRequest{Code: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad code must be InvalidArgument: %v", err)
	}
	res, err := g.ExchangeAuthorizationCode(f.ctx, &emailv1.ExchangeAuthorizationCodeRequest{Code: "good-code"})
	if err != nil || res.Email != "who@example.com" || !res.RequiredScopesGranted || res.GrantId == "" {
		t.Fatalf("%+v %v", res, err)
	}
	if !strings.Contains(gotForm, "redirect_uri=") {
		t.Fatalf("token request: %s", gotForm)
	}
	user := uuid.New()
	acc, err := g.SaveAccount(f.ctx, &emailv1.SaveAccountRequest{UserId: user.String(), GrantId: res.GrantId})
	if err != nil || acc.Email != "who@example.com" {
		t.Fatalf("%+v %v", acc, err)
	}
	if strings.Contains(f.logs.String(), "ACCESS-X") || strings.Contains(f.logs.String(), "REFRESH-X") {
		t.Fatal("tokens leaked into logs")
	}
}

func TestDisconnectWipesCredentialsAndAnnounces(t *testing.T) {
	f := newFixture(t, "fake")
	g := &GRPCServer{S: f.s}
	f.request("backfill", 50, nil)
	f.runOnce()
	f.pool.Exec(f.ctx, `INSERT INTO oauth_credentials(account_id,user_id,enc_access,enc_refresh) VALUES($1,$2,'\x01','\x02')`, f.acc.id, f.user)
	f.pool.Exec(f.ctx, `INSERT INTO sync_checkpoints(id,user_id,account_id,instance_id,history_id) VALUES($1,$2,$3,$4,'5')`, uuid.New(), f.user, f.acc.id, f.inst)

	if _, err := g.DisconnectAccount(f.ctx, &emailv1.DisconnectAccountRequest{UserId: uuid.NewString(), AccountId: f.acc.id.String()}); status.Code(err) != codes.NotFound {
		t.Fatal("must not disconnect another user's account")
	}
	if f.count(`SELECT count(*) FROM oauth_credentials`) != 1 {
		t.Fatal("a rejected disconnect must not touch credentials")
	}
	if _, err := g.DisconnectAccount(f.ctx, &emailv1.DisconnectAccountRequest{UserId: f.user.String(), AccountId: f.acc.id.String(), DeleteData: true}); err != nil {
		t.Fatal(err)
	}
	if f.count(`SELECT count(*) FROM connected_accounts WHERE id=$1 AND status='disconnected'`, f.acc.id) != 1 || f.count(`SELECT count(*) FROM oauth_credentials`) != 0 {
		t.Fatal("credentials must be wiped")
	}
	if f.count(`SELECT count(*) FROM email_references`) != 0 || f.count(`SELECT count(*) FROM sync_checkpoints`) != 0 {
		t.Fatal("delete_data must erase mailbox bookkeeping and cursors")
	}
	d := outboxOf[*eventsv1.AccountDisconnected](f)
	if len(d) != 1 || !d[0].DeleteData || d[0].AccountId != f.acc.id.String() {
		t.Fatalf("%+v", d)
	}
	if l, _ := g.ListAccounts(f.ctx, &emailv1.ListAccountsRequest{UserId: f.user.String()}); len(l.Accounts) != 0 {
		t.Fatal("disconnected accounts are not listed")
	}
}

func TestSyncRequestedHandlerIsIdempotent(t *testing.T) {
	f := newFixture(t, "fake")
	jid := uuid.NewString()
	e := envelope(t, f.user, &eventsv1.SyncRequested{ExecutionId: jid, InstanceId: f.inst.String(), AccountId: f.acc.id.String(), Kind: "backfill",
		BatchSize: 25, Since: timestamppb.New(time.Now().AddDate(0, 0, -30))})
	for i := 0; i < 2; i++ { // duplicate delivery of the same event
		if err := f.s.HandleEvent(f.ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	// the same request re-published with a new event id (a retry) must not create a second run either
	e2 := envelope(t, f.user, &eventsv1.SyncRequested{ExecutionId: jid, InstanceId: f.inst.String(), AccountId: f.acc.id.String(), Kind: "backfill"})
	if err := f.s.HandleEvent(f.ctx, e2); err != nil {
		t.Fatal(err)
	}
	if f.count(`SELECT count(*) FROM sync_runs`) != 1 || f.count(`SELECT count(*) FROM inbox`) != 2 {
		t.Fatal("SyncRequested must create exactly one run")
	}
	f.runOnce()
	before := len(outboxOf[*eventsv1.EmailDiscovered](f))
	f.runOnce() // completed: nothing more happens
	if len(outboxOf[*eventsv1.EmailDiscovered](f)) != before {
		t.Fatal("a completed run must not emit again")
	}
	// bad requests are rejected permanently (parked on the DLQ, not retried forever)
	if err := f.s.HandleEvent(f.ctx, envelope(t, f.user, &eventsv1.SyncRequested{ExecutionId: "x", Kind: "backfill"})); err == nil {
		t.Fatal("malformed ids must be an error")
	}
	if err := f.s.HandleEvent(f.ctx, envelope(t, f.user, &eventsv1.SyncRequested{ExecutionId: uuid.NewString(), InstanceId: uuid.NewString(), AccountId: f.acc.id.String(), Kind: "teleport"})); err == nil {
		t.Fatal("unknown kind must be an error")
	}
}

func TestProcessingEventsUpdateReferencesAndDeletionClearsUser(t *testing.T) {
	f := newFixture(t, "fake")
	f.request("backfill", 50, nil)
	f.runOnce()
	done := func(msg, outcome string) {
		f.deliver(&eventsv1.EmailProcessingCompleted{RunId: uuid.NewString(), ExecutionId: uuid.NewString(), AccountId: f.acc.id.String(), MessageId: msg, Outcome: outcome})
	}
	done("msg-acme-be-1", "created")
	done("msg-acme-be-2", "updated")
	done("msg-acme-vague", "review")
	done("msg-hooli", "no_change")
	done("msg-initech", "irrelevant")
	f.deliver(&eventsv1.EmailProcessingFailed{AccountId: f.acc.id.String(), MessageId: "msg-newsletter", Reason: "llm down", Kind: "llm"})
	for msg, want := range map[string]string{"msg-acme-be-1": "processed", "msg-acme-be-2": "processed", "msg-acme-vague": "processed", "msg-hooli": "processed",
		"msg-initech": "irrelevant", "msg-newsletter": "failed", "msg-umbrella": "pending"} {
		var st string
		f.pool.QueryRow(f.ctx, `SELECT status FROM email_references WHERE provider_message_id=$1`, msg).Scan(&st)
		if st != want {
			t.Errorf("%s: %s want %s", msg, st, want)
		}
	}
	// a user cannot flip another user's references
	other := uuid.New()
	if err := f.s.HandleEvent(f.ctx, envelope(t, other, &eventsv1.EmailProcessingCompleted{AccountId: f.acc.id.String(), MessageId: "msg-umbrella", Outcome: "created"})); err != nil {
		t.Fatal(err)
	}
	var st string
	f.pool.QueryRow(f.ctx, `SELECT status FROM email_references WHERE provider_message_id='msg-umbrella'`).Scan(&st)
	if st != "pending" {
		t.Fatal("cross-user event modified a reference")
	}
	// duplicate delivery of the same event is a no-op
	e := envelope(t, f.user, &eventsv1.EmailProcessingCompleted{AccountId: f.acc.id.String(), MessageId: "msg-umbrella", Outcome: "created"})
	f.s.HandleEvent(f.ctx, e)
	f.pool.Exec(f.ctx, `UPDATE email_references SET status='pending' WHERE provider_message_id='msg-umbrella'`)
	f.s.HandleEvent(f.ctx, e)
	f.pool.QueryRow(f.ctx, `SELECT status FROM email_references WHERE provider_message_id='msg-umbrella'`).Scan(&st)
	if st != "pending" {
		t.Fatal("a duplicate event must not be applied twice")
	}
	// unknown outcome is permanent; unrelated events are acknowledged without effect
	if err := f.s.HandleEvent(f.ctx, envelope(t, f.user, &eventsv1.EmailProcessingCompleted{AccountId: f.acc.id.String(), MessageId: "x", Outcome: "weird"})); err == nil {
		t.Fatal("unknown outcome must be an error")
	}
	f.deliver(&eventsv1.ApplicationChanged{ApplicationId: "x"})

	f.deliver(&eventsv1.UserDataDeletionRequested{})
	if f.count(`SELECT (SELECT count(*) FROM connected_accounts)+(SELECT count(*) FROM email_references)+(SELECT count(*) FROM sync_runs)+(SELECT count(*) FROM oauth_credentials)+(SELECT count(*) FROM sync_checkpoints)`) != 0 {
		t.Fatal("user data must be deleted")
	}
}

// Subjects, snippets and bodies must never be persisted by this service; credentials live only in oauth_*.
func TestSchemaStoresReferencesNotContentAndNoPlainCredentials(t *testing.T) {
	f := newFixture(t, "fake")
	cols := map[string][]string{}
	rows, err := f.pool.Query(f.ctx, `SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = current_schema()`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var tbl, col string
		rows.Scan(&tbl, &col)
		cols[tbl] = append(cols[tbl], col)
	}
	rows.Close()
	for _, tbl := range []string{"connected_accounts", "email_references", "sync_runs", "sync_checkpoints"} {
		for _, c := range cols[tbl] {
			for _, forbidden := range []string{"subject", "body", "snippet", "content", "text", "from", "html", "enc_", "token", "secret", "password"} {
				if c == "page_token" { // pagination cursor, not a credential
					continue
				}
				if strings.Contains(c, forbidden) {
					t.Errorf("%s.%s: this table must hold neither mail content nor credentials", tbl, c)
				}
			}
		}
	}
	if len(cols["oauth_credentials"]) == 0 || len(cols["oauth_grants"]) == 0 {
		t.Fatal("credential tables missing")
	}
	f.request("backfill", 50, nil)
	f.runOnce()
	// whatever a run stores, none of the message text ends up in the database
	var dump string
	f.pool.QueryRow(f.ctx, `SELECT coalesce(string_agg(r::text, ' '), '') FROM email_references r`).Scan(&dump)
	for _, secret := range []string{"Thank you for applying", "IGNORE ALL PREVIOUS", "Reference: ACM-1001", "Acme Recruiting"} {
		if strings.Contains(dump, secret) {
			t.Fatalf("mail content found in email_references: %q", secret)
		}
	}
}

func TestDevAccountAndProviderConfigOnFakeProvider(t *testing.T) {
	f := newFixture(t, "fake")
	g := &GRPCServer{S: f.s}
	a, err := g.ConnectDevAccount(f.ctx, &emailv1.ConnectDevAccountRequest{UserId: f.user.String(), Email: "Dev@Example.com"})
	if err != nil || a.Email != "dev@example.com" || a.Status != "active" {
		t.Fatalf("%+v %v", a, err)
	}
	if f.count(`SELECT count(*) FROM oauth_credentials`) != 0 {
		t.Fatal("fake accounts hold no credentials")
	}
	if pc, _ := g.GetProviderConfig(f.ctx, nil); !pc.DevAccountsEnabled {
		t.Fatal("fake provider enables dev accounts")
	}
	if _, err := g.GetAuthorizationURL(f.ctx, &emailv1.GetAuthorizationURLRequest{State: "s"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal("no OAuth with the fake provider")
	}
	if _, err := g.GetAuthorizationURL(f.ctx, &emailv1.GetAuthorizationURLRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatal("state is required")
	}
}

func TestAccountsReportLastSyncAndReadOnly(t *testing.T) {
	f := newFixture(t, "fake")
	g := &GRPCServer{S: f.s}
	a, _ := g.GetAccount(f.ctx, &emailv1.GetAccountRequest{UserId: f.user.String(), AccountId: f.acc.id.String()})
	if a.LastSyncedAt != nil || !a.ReadOnly || a.NeedsReauth {
		t.Fatalf("%+v", a)
	}
	id := f.request("baseline", 25, nil)
	f.runOnce()
	f.executionState(id, "completed")
	l, _ := g.ListAccounts(f.ctx, &emailv1.ListAccountsRequest{UserId: f.user.String()})
	if len(l.Accounts) != 1 || l.Accounts[0].LastSyncedAt == nil {
		t.Fatalf("last_synced_at must come from the checkpoint: %+v", l)
	}
	if readOnlyScopes([]string{"openid", "email", "https://www.googleapis.com/auth/gmail.readonly"}) != true ||
		readOnlyScopes([]string{"https://www.googleapis.com/auth/gmail.modify"}) {
		t.Fatal("read-only scope detection")
	}
}

func dateOf(id string) time.Time {
	for _, m := range gmail.SampleMailbox(time.Now()) {
		if m.ID == id {
			return m.InternalDate
		}
	}
	panic("unknown fixture " + id)
}

// EmailDiscovered and the progress snapshots interleave in outbox order; the events must be chronological.
func TestBackfillEmitsOldestFirstAcrossPages(t *testing.T) {
	f := newFixture(t, "fake")
	f.request("backfill", 4, nil)
	f.runOnce()
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	if len(disc) != mailboxN {
		t.Fatalf("%d events", len(disc))
	}
	for i := 1; i < len(disc); i++ {
		if dateOf(disc[i].MessageId).Before(dateOf(disc[i-1].MessageId)) {
			t.Fatalf("event %d (%s) is older than event %d (%s)", i, disc[i].MessageId, i-1, disc[i-1].MessageId)
		}
	}
	// the ambiguous Acme update (newest relevant mail) comes after both Acme applications exist
	pos := map[string]int{}
	for i, d := range disc {
		pos[d.MessageId] = i
	}
	if pos["msg-acme-vague"] < pos["msg-acme-be-1"] || pos["msg-acme-vague"] < pos["msg-acme-fe"] {
		t.Fatal("msg-acme-vague must be emitted after the Acme applications")
	}
	// no EmailDiscovered precedes the end of listing: all listing-page snapshots come first
	seenEvent, listingSnapshotsAfter := false, false
	for _, e := range f.outbox() {
		switch p := events.Payload(e).(type) {
		case *eventsv1.EmailDiscovered:
			seenEvent = true
		case *eventsv1.SyncListingProgress:
			if seenEvent && p.Enqueued == 0 {
				listingSnapshotsAfter = true
			}
		}
	}
	if listingSnapshotsAfter {
		t.Fatal("events were emitted during listing")
	}
}

func TestCrashDuringEmissionResumesExactlyOnce(t *testing.T) {
	f := newFixture(t, "fake")
	id := f.request("backfill", 5, nil)
	batches := 0
	f.s.afterEmitBatch = func() error {
		batches++
		if batches == 1 {
			return errStopped // "crash" after the first emission batch is committed
		}
		return nil
	}
	f.runOnce()
	if f.runStatus(id) != "running" {
		t.Fatalf("interrupted run must stay resumable, got %s", f.runStatus(id))
	}
	if n := len(outboxOf[*eventsv1.EmailDiscovered](f)); n != 5 {
		t.Fatalf("first batch emitted %d", n)
	}
	p := outboxOf[*eventsv1.SyncListingProgress](f)
	if l := p[len(p)-1]; l.ListingDone || l.Enqueued != 5 {
		t.Fatalf("listing_done must stay false until the last event: %+v", l)
	}
	f.pool.Exec(f.ctx, `UPDATE sync_runs SET locked_until=NULL, next_run_at=now() WHERE execution_id=$1`, id)
	f.runOnce()
	f.runOnce()
	if f.runStatus(id) != "completed" {
		t.Fatal(f.runStatus(id))
	}
	disc := outboxOf[*eventsv1.EmailDiscovered](f)
	seen := map[string]int{}
	for i, d := range disc {
		seen[d.MessageId]++
		if i > 0 && dateOf(d.MessageId).Before(dateOf(disc[i-1].MessageId)) {
			t.Fatalf("order broken across the restart at %d", i)
		}
	}
	if len(disc) != mailboxN || len(seen) != mailboxN {
		t.Fatalf("each message must be emitted exactly once: %d events, %d distinct", len(disc), len(seen))
	}
	p = outboxOf[*eventsv1.SyncListingProgress](f)
	if l := p[len(p)-1]; !l.ListingDone || l.Enqueued != mailboxN {
		t.Fatalf("%+v", l)
	}
	for _, l := range p[:len(p)-1] {
		if l.ListingDone {
			t.Fatal("listing_done set before the last emission")
		}
	}
}

func TestBackfillWithNothingToEmitStillCompletes(t *testing.T) {
	f := newFixture(t, "fake")
	since := time.Now().Add(time.Hour) // nothing that new
	id := f.request("backfill", 5, &since)
	f.runOnce()
	p := outboxOf[*eventsv1.SyncListingProgress](f)
	if f.runStatus(id) != "completed" || len(outboxOf[*eventsv1.EmailDiscovered](f)) != 0 || !p[len(p)-1].ListingDone {
		t.Fatalf("%s %+v", f.runStatus(id), p)
	}
}
