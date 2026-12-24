package orchestration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	aiv1 "orchhub/internal/gen/aiv1"
	emailv1 "orchhub/internal/gen/emailv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	pb "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/pgtest"
)

// fakeEmail is an in-memory Email Integration Service: accounts belong to one user, like the real one.
type fakeEmail struct {
	emailv1.EmailIntegrationServiceClient
	mu       sync.Mutex
	accounts map[string]*emailv1.Account // key: account id
	owner    map[string]string           // account id -> user id
	down     bool
}

func (f *fakeEmail) GetAccount(_ context.Context, r *emailv1.GetAccountRequest, _ ...grpc.CallOption) (*emailv1.Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.accounts[r.AccountId]; ok && f.owner[r.AccountId] == r.UserId {
		return a, nil
	}
	return nil, status.Error(codes.NotFound, "no such account")
}

func (f *fakeEmail) ListAccounts(_ context.Context, r *emailv1.ListAccountsRequest, _ ...grpc.CallOption) (*emailv1.ListAccountsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return nil, status.Error(codes.Unavailable, "email down")
	}
	out := &emailv1.ListAccountsResponse{}
	for id, a := range f.accounts {
		if f.owner[id] == r.UserId {
			out.Accounts = append(out.Accounts, a)
		}
	}
	return out, nil
}

func (f *fakeEmail) add(user uuid.UUID, email, st string, created time.Time) uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := uuid.New()
	f.accounts[id.String()] = &emailv1.Account{Id: id.String(), Provider: "gmail", Email: email, Status: st, CreatedAt: timestamppb.New(created)}
	f.owner[id.String()] = user.String()
	return id
}

type fakeAI struct {
	aiv1.AIServiceClient
	ready  bool
	reason string
	down   bool
}

func (f *fakeAI) GetStatus(context.Context, *aiv1.GetStatusRequest, ...grpc.CallOption) (*aiv1.GetStatusResponse, error) {
	if f.down {
		return nil, status.Error(codes.Unavailable, "ai down")
	}
	return &aiv1.GetStatusResponse{Ready: f.ready, Reason: f.reason}, nil
}

type env struct {
	t     *testing.T
	svc   *Service
	srv   *Server
	pool  *pgxpool.Pool
	email *fakeEmail
	ai    *fakeAI
	user  uuid.UUID
	other uuid.UUID
}

func setup(t *testing.T) *env {
	t.Helper()
	pool := pgtest.Pool(t, migrationsFS, "migrations")
	em := &fakeEmail{accounts: map[string]*emailv1.Account{}, owner: map[string]string{}}
	ai := &fakeAI{ready: true}
	svc := &Service{Pool: pool, Email: em, AI: ai}
	return &env{t: t, svc: svc, srv: &Server{S: svc}, pool: pool, email: em, ai: ai, user: uuid.New(), other: uuid.New()}
}

const tmpl = "job-application"

// account connects a Gmail account for the main user.
func (e *env) account() uuid.UUID {
	return e.email.add(e.user, "me@example.com", "active", time.Now())
}

func (e *env) activate() *pb.Instance {
	e.t.Helper()
	i, err := e.svc.ActivateOrchestrator(context.Background(), e.user, tmpl)
	if err != nil {
		e.t.Fatal(err)
	}
	return i
}

func (e *env) configure(i *pb.Instance, acc uuid.UUID, window string) *pb.Instance {
	e.t.Helper()
	r, err := e.svc.ConfigureHistoricalImport(context.Background(), e.user, uuid.MustParse(i.Id), acc, window)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

// started runs the whole onboarding (activate, configure, start) and returns the instance and its first execution.
func (e *env) started(window string) (*pb.Instance, *pb.Execution) {
	e.t.Helper()
	acc := e.account()
	i := e.configure(e.activate(), acc, window)
	x, err := e.svc.StartTracking(context.Background(), e.user, uuid.MustParse(i.Id))
	if err != nil {
		e.t.Fatal(err)
	}
	i, _ = e.svc.GetInstance(context.Background(), e.user, uuid.MustParse(i.Id))
	return i, x
}

func (e *env) deliverAs(user uuid.UUID, p proto.Message) *eventsv1.Envelope {
	e.t.Helper()
	ev, err := events.New("test", user.String(), "corr", p)
	if err != nil {
		e.t.Fatal(err)
	}
	e.redeliver(ev)
	return ev
}

// deliver wraps payload in an envelope and runs it through HandleEvent (like the Kafka consumer).
func (e *env) deliver(p proto.Message) *eventsv1.Envelope { return e.deliverAs(e.user, p) }

func (e *env) redeliver(ev *eventsv1.Envelope) {
	e.t.Helper()
	if err := e.svc.HandleEvent(context.Background(), ev); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) outbox() []*eventsv1.Envelope {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(), `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventsv1.Envelope
	for rows.Next() {
		var b []byte
		rows.Scan(&b)
		var ev eventsv1.Envelope
		if err := proto.Unmarshal(b, &ev); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, &ev)
	}
	return out
}

func (e *env) outboxTypes() map[string]int {
	m := map[string]int{}
	for _, ev := range e.outbox() {
		m[ev.Type]++
	}
	return m
}

func (e *env) exec(id string) *pb.Execution {
	e.t.Helper()
	j, err := scanExec(e.pool.QueryRow(context.Background(), `SELECT `+execCols+` FROM executions WHERE id=$1`, id))
	if err != nil {
		e.t.Fatal(err)
	}
	return j
}

func (e *env) inst(id string) *pb.Instance {
	e.t.Helper()
	i, err := e.svc.GetInstance(context.Background(), e.user, uuid.MustParse(id))
	if err != nil {
		e.t.Fatal(err)
	}
	return i
}

func progress(exec, inst string, enq int32, done bool, hist string) *eventsv1.SyncListingProgress {
	return &eventsv1.SyncListingProgress{ExecutionId: exec, InstanceId: inst, Discovered: enq, Enqueued: enq, ListingDone: done, NewHistoryId: hist}
}

func completed(exec, acc, msg, outcome string) *eventsv1.EmailProcessingCompleted {
	return &eventsv1.EmailProcessingCompleted{RunId: uuid.NewString(), ExecutionId: exec, AccountId: acc, MessageId: msg, Outcome: outcome}
}

// ---------------------------------------------------------------------------------------------------------------------

func TestConfigValidationAndWindows(t *testing.T) {
	for _, c := range []cfgJSON{{0, 25}, {15, 0}, {15, 101}, {2000, 25}} {
		if c.validate() == nil {
			t.Errorf("%+v should be invalid", c)
		}
	}
	if (cfgJSON{15, 25}).validate() != nil {
		t.Error("default config should be valid")
	}
	now := time.Now()
	for w, want := range map[string]struct {
		kind string
		ago  time.Duration
	}{"24h": {"backfill", 24 * time.Hour}, "7d": {"backfill", 7 * 24 * time.Hour}, "30d": {"backfill", 30 * 24 * time.Hour}} {
		since, kind, err := windowSince(w, now)
		if err != nil || kind != want.kind || now.Sub(since) < want.ago-time.Minute || now.Sub(since) > want.ago+time.Minute {
			t.Errorf("%s -> %v %s %v", w, since, kind, err)
		}
	}
	if _, kind, err := windowSince("now", now); err != nil || kind != "baseline" {
		t.Errorf("now: %s %v", kind, err)
	}
	if _, _, err := windowSince("1y", now); err == nil {
		t.Error("invalid window accepted")
	}
}

func TestTemplatesCatalog(t *testing.T) {
	e := setup(t)
	ts, err := e.svc.ListTemplates(context.Background())
	if err != nil || len(ts) != 4 {
		t.Fatalf("%v %v", ts, err)
	}
	if ts[0].Id != tmpl || ts[0].Name != "Job Application Tracking" || ts[0].Availability != "available" {
		t.Fatalf("job template: %+v", ts[0])
	}
	for _, c := range ts[1:] {
		if c.Availability != "coming_soon" {
			t.Errorf("%s should be coming soon", c.Id)
		}
	}
	// coming-soon templates cannot be activated
	_, err = e.svc.ActivateOrchestrator(context.Background(), e.user, "medical-bills")
	if status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("coming soon: %v", err)
	}
	if _, err := e.svc.ActivateOrchestrator(context.Background(), e.user, "nope"); status.Code(mapErr(err)) != codes.NotFound {
		t.Fatalf("unknown template: %v", err)
	}
}

func TestOnboardingNewUserWithoutAccount(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i := e.activate()
	if i.Status != stAwaitingInt || i.OnboardingComplete || i.Name != "Job Application Tracking" || i.Schedule == nil || i.Schedule.Enabled {
		t.Fatalf("new user instance: %+v", i)
	}
	id := uuid.MustParse(i.Id)
	// the user connects Gmail -> integration event advances the instance and selects the account
	acc := e.account()
	e.deliver(&eventsv1.AccountStatusChanged{AccountId: acc.String(), AccountEmail: "me@example.com", Status: "active"})
	i = e.inst(i.Id)
	if i.Status != stAwaitingCfg || i.AccountId != acc.String() || i.AccountEmail != "me@example.com" {
		t.Fatalf("after account event: %+v", i)
	}
	// start before configuring is refused and nothing is requested
	if _, err := e.svc.StartTracking(ctx, e.user, id); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("start before configure: %v", err)
	}
	i = e.configure(i, acc, "7d")
	if i.Status != stReady || i.HistoryWindow != "7d" || i.OnboardingComplete {
		t.Fatalf("configure: %+v", i)
	}
	if e.outboxTypes()["SyncRequested"] != 0 {
		t.Fatal("configuring must not start a sync")
	}
	x, err := e.svc.StartTracking(ctx, e.user, id)
	if err != nil || x.Kind != "backfill" || x.Status != "queued" {
		t.Fatalf("start: %+v %v", x, err)
	}
	i = e.inst(i.Id)
	if i.Status != stActive || !i.OnboardingComplete || !i.Schedule.Enabled || i.LatestExecution.Id != x.Id {
		t.Fatalf("after start: %+v", i)
	}
	// idempotent: same execution, no second SyncRequested
	x2, err := e.svc.StartTracking(ctx, e.user, id)
	if err != nil || x2.Id != x.Id || e.outboxTypes()["SyncRequested"] != 1 {
		t.Fatalf("start twice: %+v %v %v", x2, err, e.outboxTypes())
	}
	// SyncRequested carries the backfill bound, account, kind, instance/execution scope and no history cursor
	var req *eventsv1.SyncRequested
	var scope *eventsv1.Envelope
	for _, ev := range e.outbox() {
		if m, ok := events.Payload(ev).(*eventsv1.SyncRequested); ok {
			req, scope = m, ev
		}
	}
	if req.Kind != "backfill" || req.ExecutionId != x.Id || req.AccountId != acc.String() || req.BatchSize != 25 ||
		scope.OrchestratorInstanceId != i.Id || scope.ExecutionId != x.Id || scope.SchemaVersion != 1 || scope.UserId != e.user.String() {
		t.Fatalf("SyncRequested: %+v / %+v", req, scope)
	}
	if d := time.Since(req.Since.AsTime()); d < 7*24*time.Hour-time.Minute || d > 7*24*time.Hour+time.Minute {
		t.Fatalf("since is %v ago", d)
	}
}

func TestOnboardingUserWithExistingAccount(t *testing.T) {
	e := setup(t)
	old := e.email.add(e.user, "old@example.com", "active", time.Now().Add(-48*time.Hour))
	newer := e.email.add(e.user, "new@example.com", "active", time.Now().Add(-time.Hour))
	e.email.add(e.user, "dead@example.com", "expired", time.Now()) // never selected
	e.email.add(e.other, "other@example.com", "active", time.Now())
	_ = old
	i := e.activate()
	if i.Status != stAwaitingCfg || i.AccountId != newer.String() {
		t.Fatalf("should auto-select the most recent active account: %+v", i)
	}
}

func TestActivationIsIdempotent(t *testing.T) {
	e := setup(t)
	a := e.activate()
	b := e.activate()
	if a.Id != b.Id {
		t.Fatal("repeated activation created a second instance")
	}
	// concurrent activations converge on one row
	e2 := setup(t)
	var wg sync.WaitGroup
	ids := make([]string, 8)
	for n := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			i, err := e2.svc.ActivateOrchestrator(context.Background(), e2.user, tmpl)
			if err != nil {
				t.Error(err)
				return
			}
			ids[n] = i.Id
		}()
	}
	wg.Wait()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("concurrent activation produced different instances: %v", ids)
		}
	}
	var n int
	e2.pool.QueryRow(context.Background(), `SELECT count(*) FROM orchestrator_instances`).Scan(&n)
	if n != 1 {
		t.Fatalf("%d instance rows", n)
	}
	var s int
	e2.pool.QueryRow(context.Background(), `SELECT count(*) FROM schedules`).Scan(&s)
	if s != 1 {
		t.Fatalf("%d schedule rows", s)
	}
	// activating an instance that finished onboarding keeps it as it is (existing users do not repeat onboarding)
	e3 := setup(t)
	i, _ := e3.started("24h")
	again := e3.activate()
	if again.Id != i.Id || again.Status != stActive || !again.OnboardingComplete {
		t.Fatalf("activation reset an onboarded instance: %+v", again)
	}
}

func TestActivationSurvivesEmailOutage(t *testing.T) {
	e := setup(t)
	e.email.down = true
	i := e.activate()
	if i.Status != stInitializing {
		t.Fatalf("status %s", i.Status)
	}
	e.email.down = false
	if i = e.activate(); i.Status != stAwaitingInt {
		t.Fatalf("a repeated activation should resolve it: %s", i.Status)
	}
}

func TestEveryHistoryWindow(t *testing.T) {
	for _, tc := range []struct{ window, kind string }{{"24h", "backfill"}, {"7d", "backfill"}, {"30d", "backfill"}, {"now", "baseline"}} {
		e := setup(t)
		i, x := e.started(tc.window)
		if x.Kind != tc.kind || i.HistoryWindow != tc.window {
			t.Fatalf("%s: %+v / %+v", tc.window, x, i)
		}
		for _, ev := range e.outbox() {
			if m, ok := events.Payload(ev).(*eventsv1.SyncRequested); ok {
				if (tc.kind == "baseline") != (m.Since == nil) || m.Kind != tc.kind {
					t.Fatalf("%s: SyncRequested %+v", tc.window, m)
				}
			}
		}
	}
}

func TestBaselineCompletesWithoutMessages(t *testing.T) {
	e := setup(t)
	i, x := e.started("now")
	e.deliver(progress(x.Id, i.Id, 0, true, "h-now"))
	if got := e.exec(x.Id); got.Status != "completed" {
		t.Fatalf("baseline should complete: %+v", got)
	}
	i = e.inst(i.Id)
	if i.Health != "healthy" || i.LastSuccessAt == nil || i.Schedule.NextRunAt == nil || !i.Schedule.NextRunAt.AsTime().After(time.Now().Add(14*time.Minute)) {
		t.Fatalf("instance after baseline: %+v / %+v", i, i.Schedule)
	}
	// the completion event is what makes the integration service commit its cursor
	found := false
	for _, ev := range e.outbox() {
		if m, ok := events.Payload(ev).(*eventsv1.SyncStateChanged); ok && m.Status == "completed" && m.Kind == "baseline" {
			found = true
		}
	}
	if !found {
		t.Fatal("no SyncStateChanged{completed}")
	}
}

func TestConfigureErrors(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i := e.activate()
	id := uuid.MustParse(i.Id)
	acc := e.account()
	if _, err := e.svc.ConfigureHistoricalImport(ctx, e.user, id, acc, "1y"); status.Code(mapErr(err)) != codes.InvalidArgument {
		t.Fatalf("bad window: %v", err)
	}
	foreign := e.email.add(e.other, "x@example.com", "active", time.Now())
	if _, err := e.svc.ConfigureHistoricalImport(ctx, e.user, id, foreign, "24h"); status.Code(mapErr(err)) != codes.NotFound {
		t.Fatalf("foreign account: %v", err)
	}
	expired := e.email.add(e.user, "e@example.com", "expired", time.Now())
	if _, err := e.svc.ConfigureHistoricalImport(ctx, e.user, id, expired, "24h"); err != ErrNeedsReauth {
		t.Fatalf("expired account: %v", err)
	}
	if _, err := e.svc.ConfigureHistoricalImport(ctx, e.user, uuid.New(), acc, "24h"); err != ErrNotFound {
		t.Fatalf("unknown instance: %v", err)
	}
	// reconfiguring before the start is allowed; after the start it is not
	e.configure(i, acc, "24h")
	e.configure(i, acc, "30d")
	if _, err := e.svc.StartTracking(ctx, e.user, id); err != nil {
		t.Fatal(err)
	}
	if _, err := e.svc.ConfigureHistoricalImport(ctx, e.user, id, acc, "now"); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("configure after start: %v", err)
	}
}

func TestGateBlocksStartBeforeReadingMail(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	acc := e.account()
	i := e.configure(e.activate(), acc, "24h")
	e.ai.ready, e.ai.reason = false, "LLM_ALLOW_EMAIL_CONTENT is false"
	_, err := e.svc.StartTracking(ctx, e.user, uuid.MustParse(i.Id))
	if status.Code(mapErr(err)) != codes.FailedPrecondition || err == nil || !contains(err.Error(), e.ai.reason) {
		t.Fatalf("gate: %v", err)
	}
	if e.outboxTypes()["SyncRequested"] != 0 || e.inst(i.Id).Status != stReady {
		t.Fatal("gate closed must not start anything and must leave the instance ready")
	}
	e.ai.down = true
	if _, err := e.svc.StartTracking(ctx, e.user, uuid.MustParse(i.Id)); status.Code(err) != codes.Unavailable {
		t.Fatalf("AI unreachable: %v", err)
	}
	e.ai.down, e.ai.ready = false, true
	if _, err := e.svc.StartTracking(ctx, e.user, uuid.MustParse(i.Id)); err != nil {
		t.Fatalf("retry after the gate opened: %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestSettlementExactlyOnceAndCompletion(t *testing.T) {
	e := setup(t)
	i, x := e.started("7d")
	acc := i.AccountId
	e.deliver(progress(x.Id, i.Id, 4, true, "h42"))
	if got := e.exec(x.Id); got.Status != "running" {
		t.Fatalf("status %s", got.Status)
	}
	first := e.deliver(completed(x.Id, acc, "m1", "created"))
	e.redeliver(first)                                                                          // same event redelivered: inbox dedupe
	e.deliver(completed(x.Id, acc, "m1", "created"))                                            // new event, same message: settled once only
	e.deliver(completed(x.Id, acc, "m1", "updated"))                                            // different outcome for an already settled message: still once
	e.deliver(&eventsv1.EmailProcessingFailed{ExecutionId: x.Id, MessageId: "m1", Kind: "llm"}) // cross-event redelivery
	if c := e.exec(x.Id).Counters; c.Processed != 1 || c.AppsCreated != 1 || c.AppsUpdated != 0 || c.Relevant != 1 || c.Failed != 0 {
		t.Fatalf("double counting: %+v", c)
	}
	e.deliver(completed(x.Id, acc, "m2", "irrelevant"))
	e.deliver(completed(x.Id, acc, "m4", "review"))
	if e.exec(x.Id).Status != "running" {
		t.Fatal("completed too early")
	}
	e.deliver(&eventsv1.EmailProcessingFailed{ExecutionId: x.Id, AccountId: acc, MessageId: "m3", Kind: "llm", Permanent: true})
	j := e.exec(x.Id)
	if j.Status != "completed" || j.Counters.Failed != 1 || j.Counters.LlmFailures != 1 || j.Counters.Processed != 3 || j.Counters.Relevant != 2 {
		t.Fatalf("not completed correctly: %+v %+v", j, j.Counters)
	}
	inst := e.inst(i.Id)
	if inst.Health != "degraded" || inst.LastSuccessAt == nil || inst.Status != stActive {
		t.Fatalf("instance not updated: %+v", inst)
	}
	// late events for a finished execution are ignored
	e.deliver(progress(x.Id, i.Id, 99, true, ""))
	e.deliver(completed(x.Id, acc, "late", "created"))
	if c := e.exec(x.Id).Counters; c.Enqueued != 4 || c.Processed != 3 {
		t.Fatalf("finished execution mutated: %+v", c)
	}
	if n := e.outboxTypes()["SyncStateChanged"]; n < 3 {
		t.Fatalf("expected state events, got %v", e.outboxTypes())
	}
	var rows int
	e.pool.QueryRow(context.Background(), `SELECT count(*) FROM execution_messages WHERE execution_id=$1`, x.Id).Scan(&rows)
	if rows != 4 {
		t.Fatalf("execution_messages rows: %d", rows)
	}
}

func TestProviderFailureCounters(t *testing.T) {
	e := setup(t)
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 2, true, ""))
	e.deliver(&eventsv1.EmailProcessingFailed{ExecutionId: x.Id, MessageId: "a", Kind: "provider"})
	e.deliver(&eventsv1.EmailProcessingFailed{ExecutionId: x.Id, MessageId: "b", Kind: "gate", Permanent: true})
	c := e.exec(x.Id).Counters
	if c.Failed != 2 || c.ProviderErrors != 1 || c.LlmFailures != 0 || e.exec(x.Id).Status != "completed" {
		t.Fatalf("%+v", c)
	}
}

func TestListingSnapshotIsOrderSafe(t *testing.T) {
	e := setup(t)
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 5, false, "h5"))
	e.deliver(progress(x.Id, i.Id, 2, false, "")) // stale snapshot
	if c := e.exec(x.Id).Counters; c.Enqueued != 5 || c.Discovered != 5 {
		t.Fatalf("snapshot regressed: %+v", c)
	}
	// listing_done can arrive before the last per-message events and listing_done never flips back
	e.deliver(progress(x.Id, i.Id, 5, true, "h5"))
	e.deliver(progress(x.Id, i.Id, 5, false, "h5"))
	if !func() bool {
		var d bool
		e.pool.QueryRow(context.Background(), `SELECT listing_done FROM executions WHERE id=$1`, x.Id).Scan(&d)
		return d
	}() {
		t.Fatal("listing_done regressed")
	}
	// per-message events that arrive before the listing snapshot still settle
	for _, m := range []string{"1", "2", "3", "4", "5"} {
		e.deliver(completed(x.Id, i.AccountId, m, "irrelevant"))
	}
	if e.exec(x.Id).Status != "completed" {
		t.Fatal("did not complete")
	}
}

func TestOutOfOrderProcessingBeforeListing(t *testing.T) {
	e := setup(t)
	i, x := e.started("24h")
	// the AI service can finish messages before the last listing snapshot is processed
	e.deliver(completed(x.Id, i.AccountId, "m1", "created"))
	e.deliver(completed(x.Id, i.AccountId, "m2", "created"))
	if e.exec(x.Id).Status == "completed" {
		t.Fatal("completed without a listing snapshot")
	}
	e.deliver(progress(x.Id, i.Id, 2, true, "h"))
	if e.exec(x.Id).Status != "completed" {
		t.Fatalf("should complete once the snapshot catches up: %+v", e.exec(x.Id))
	}
}

func TestPauseResumeDisableTrigger(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	id := uuid.MustParse(i.Id)
	// manual sync is refused while an execution is active
	if _, err := e.svc.TriggerSync(ctx, e.user, id); status.Code(mapErr(err)) != codes.AlreadyExists {
		t.Fatalf("trigger while running: %v", err)
	}
	p, err := e.svc.SetStatus(ctx, e.user, id, "pause")
	if err != nil || p.Status != stPaused || p.LatestExecution.Status != "paused" {
		t.Fatalf("pause: %v %+v", err, p)
	}
	if e.outboxTypes()["SyncControlRequested"] != 1 {
		t.Fatal("pause control event missing")
	}
	if _, err := e.svc.SetStatus(ctx, e.user, id, "pause"); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("pausing twice: %v", err)
	}
	if _, err := e.svc.TriggerSync(ctx, e.user, id); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("trigger while paused: %v", err)
	}
	r, err := e.svc.SetStatus(ctx, e.user, id, "resume")
	if err != nil || r.Status != stActive || r.LatestExecution.Id != x.Id || r.LatestExecution.Status != "queued" {
		t.Fatalf("resume should continue the parked execution: %v %+v", err, r)
	}
	if e.outboxTypes()["SyncRequested"] != 2 {
		t.Fatal("resume should re-request the same execution")
	}
	d, err := e.svc.SetStatus(ctx, e.user, id, "disable")
	if err != nil || d.Status != stDisabled || d.LatestExecution.Status != "cancelled" || d.Schedule.Enabled {
		t.Fatalf("disable: %v %+v", err, d)
	}
	if _, err := e.svc.SetStatus(ctx, e.user, id, "disable"); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("disable twice: %v", err)
	}
	// events for a cancelled execution are ignored
	e.deliver(completed(x.Id, i.AccountId, "x", "created"))
	if e.exec(x.Id).Counters.Processed != 0 {
		t.Fatal("cancelled execution counted an email")
	}
	if _, err := e.svc.SetStatus(ctx, e.user, id, "explode"); status.Code(mapErr(err)) != codes.InvalidArgument {
		t.Fatalf("unknown action: %v", err)
	}
	// a disabled instance can be activated again: it starts over from the onboarding steps
	re := e.activate()
	if re.Id != i.Id || re.Status != stAwaitingCfg || re.OnboardingComplete == false {
		t.Fatalf("reactivation: %+v", re)
	}
}

func TestManualSyncOnActiveInstance(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 0, true, "h1"))
	m, err := e.svc.TriggerSync(ctx, e.user, uuid.MustParse(i.Id))
	if err != nil || m.Kind != "manual" || m.Id == x.Id {
		t.Fatalf("manual: %+v %v", m, err)
	}
	e.ai.ready, e.ai.reason = false, "closed"
	e.deliver(progress(m.Id, i.Id, 0, true, "h2"))
	if _, err := e.svc.TriggerSync(ctx, e.user, uuid.MustParse(i.Id)); status.Code(mapErr(err)) != codes.FailedPrecondition {
		t.Fatalf("gate: %v", err)
	}
}

func TestAccountEventsDuringTracking(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	id := uuid.MustParse(i.Id)
	e.deliver(&eventsv1.SyncFailed{ExecutionId: x.Id, InstanceId: i.Id, Reason: "auth", ReauthRequired: true})
	got := e.inst(i.Id)
	if got.Status != stNeedsReauth || got.LatestExecution.Status != "failed" || got.Health != "failing" || got.AccountStatus != "expired" {
		t.Fatalf("reauth not applied: %+v", got)
	}
	if _, err := e.svc.TriggerSync(ctx, e.user, id); err != ErrNeedsReauth {
		t.Fatalf("trigger while needs_reauth: %v", err)
	}
	if _, err := e.svc.StartTracking(ctx, e.user, id); err != ErrNeedsReauth {
		t.Fatalf("start while needs_reauth: %v", err)
	}
	e.deliver(&eventsv1.AccountStatusChanged{AccountId: i.AccountId, AccountEmail: "me@example.com", Status: "active"})
	got = e.inst(i.Id)
	if got.Status != stActive || got.LatestExecution.Status != "queued" || got.LatestExecution.Id == x.Id || got.LatestExecution.Kind != "incremental" {
		t.Fatalf("reauthorised instance should resume with a new incremental run: %+v / %+v", got, got.LatestExecution)
	}
	e.deliver(&eventsv1.AccountStatusChanged{AccountId: i.AccountId, Status: "revoked"})
	got = e.inst(i.Id)
	if got.Status != stNeedsReauth || got.LatestExecution.Status != "cancelled" {
		t.Fatalf("revoked: %+v", got)
	}
	e.deliver(&eventsv1.AccountDisconnected{AccountId: i.AccountId})
	got = e.inst(i.Id)
	if got.Status != stDisabled || got.AccountStatus != "disconnected" || got.Schedule.Enabled {
		t.Fatalf("disconnect: %+v", got)
	}
}

func TestAccountEventsDuringOnboarding(t *testing.T) {
	e := setup(t)
	acc := e.account()
	i := e.configure(e.activate(), acc, "7d") // ready
	e.deliver(&eventsv1.AccountStatusChanged{AccountId: acc.String(), Status: "expired"})
	if got := e.inst(i.Id); got.Status != stAwaitingInt || got.AccountId != "" {
		t.Fatalf("expired while ready: %+v", got)
	}
	acc2 := e.account()
	e.deliver(&eventsv1.AccountStatusChanged{AccountId: acc2.String(), AccountEmail: "me@example.com", Status: "active"})
	i2 := e.inst(i.Id)
	if i2.Status != stAwaitingCfg || i2.AccountId != acc2.String() {
		t.Fatalf("reconnected: %+v", i2)
	}
	e.configure(i2, acc2, "24h")
	e.deliver(&eventsv1.AccountDisconnected{AccountId: acc2.String()})
	if got := e.inst(i.Id); got.Status != stAwaitingInt {
		t.Fatalf("disconnected while ready: %+v", got)
	}
}

func TestUserDataDeletion(t *testing.T) {
	e := setup(t)
	i, x := e.started("24h")
	e.deliver(completed(x.Id, i.AccountId, "m", "created"))
	// another user's data survives
	other := &env{t: t, svc: e.svc, pool: e.pool, email: e.email, user: e.other}
	other.email.add(e.other, "o@example.com", "active", time.Now())
	oi, err := e.svc.ActivateOrchestrator(context.Background(), e.other, tmpl)
	if err != nil {
		t.Fatal(err)
	}
	e.deliver(&eventsv1.UserDataDeletionRequested{})
	var n int
	e.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM orchestrator_instances WHERE user_id=$1)+(SELECT count(*) FROM executions WHERE user_id=$1)
		+(SELECT count(*) FROM execution_messages)+(SELECT count(*) FROM schedules WHERE user_id=$1)`, e.user).Scan(&n)
	if n != 0 {
		t.Fatalf("%d rows left", n)
	}
	if _, err := e.svc.GetInstance(context.Background(), e.other, uuid.MustParse(oi.Id)); err != nil {
		t.Fatalf("other user's data was deleted: %v", err)
	}
}

func TestScheduler(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	e.deliver(progress(x.Id, i.Id, 0, true, "h1")) // completes; next run is in 15 minutes
	if n, err := e.svc.ScheduleDue(ctx); err != nil || n != 0 {
		t.Fatalf("not due yet: %d %v", n, err)
	}
	e.pool.Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 minute' WHERE instance_id=$1`, i.Id)
	if n, err := e.svc.ScheduleDue(ctx); err != nil || n != 1 {
		t.Fatalf("due: %d %v", n, err)
	}
	got := e.inst(i.Id)
	if got.LatestExecution.Kind != "incremental" || got.LatestExecution.Status != "queued" || !got.Schedule.NextRunAt.AsTime().After(time.Now()) {
		t.Fatalf("scheduled: %+v %+v", got.LatestExecution, got.Schedule)
	}
	e.pool.Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 minute'`)
	if n, _ := e.svc.ScheduleDue(ctx); n != 0 {
		t.Fatal("scheduled twice while an execution is active")
	}
	// gate closed / AI unreachable: skipped silently, no failing runs
	e.pool.Exec(ctx, `UPDATE executions SET status='completed' WHERE status='queued'`)
	e.ai.ready = false
	if n, err := e.svc.ScheduleDue(ctx); n != 0 || err != nil {
		t.Fatalf("gate closed: %d %v", n, err)
	}
	e.ai.ready, e.ai.down = true, true
	if n, err := e.svc.ScheduleDue(ctx); n != 0 || err != nil {
		t.Fatalf("AI down: %d %v", n, err)
	}
	e.ai.down = false
	// paused / disabled schedules and unfinished onboarding are never run
	e.svc.SetStatus(ctx, e.user, uuid.MustParse(i.Id), "pause")
	if n, _ := e.svc.ScheduleDue(ctx); n != 0 {
		t.Fatal("scheduled a paused instance")
	}
	// schedule update
	e.svc.SetStatus(ctx, e.user, uuid.MustParse(i.Id), "resume")
	u, err := e.svc.UpdateSchedule(ctx, e.user, uuid.MustParse(i.Id), 60)
	if err != nil || u.Schedule.IntervalMinutes != 60 {
		t.Fatalf("update schedule: %v %+v", err, u)
	}
	if _, err := e.svc.UpdateSchedule(ctx, e.user, uuid.MustParse(i.Id), 0); status.Code(mapErr(err)) != codes.InvalidArgument {
		t.Fatalf("bad interval: %v", err)
	}
}

func TestSchedulerIgnoresUnfinishedOnboarding(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	acc := e.account()
	i := e.configure(e.activate(), acc, "24h")
	e.pool.Exec(ctx, `UPDATE schedules SET enabled=true, next_run_at=now() - interval '1 hour' WHERE instance_id=$1`, i.Id)
	if n, _ := e.svc.ScheduleDue(ctx); n != 0 {
		t.Fatal("scheduled an instance that is not active")
	}
}

func TestWatchdogFailsStalledExecutions(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	if n, err := e.svc.FailStalled(ctx, 30*time.Minute); err != nil || n != 0 {
		t.Fatalf("fresh execution: %d %v", n, err)
	}
	e.pool.Exec(ctx, `UPDATE executions SET status='running', last_progress_at = now() - interval '2 hours' WHERE id=$1`, x.Id)
	n, err := e.svc.FailStalled(ctx, 30*time.Minute)
	if err != nil || n != 1 {
		t.Fatalf("stalled: %d %v", n, err)
	}
	got := e.exec(x.Id)
	if got.Status != "failed" || !contains(got.Error, "stalled") {
		t.Fatalf("%+v", got)
	}
	inst := e.inst(i.Id)
	if inst.Health != "degraded" || inst.LastError == "" {
		t.Fatalf("instance: %+v", inst)
	}
	if e.outboxTypes()["SyncControlRequested"] != 1 {
		t.Fatal("integration service not told to stop")
	}
	// the instance is no longer wedged by the one-active-execution rule
	if _, err := e.svc.TriggerSync(ctx, e.user, uuid.MustParse(i.Id)); err != nil {
		t.Fatalf("new run after stall: %v", err)
	}
	// paused executions are not stalled
	e.pool.Exec(ctx, `UPDATE executions SET status='paused', last_progress_at = now() - interval '2 hours' WHERE status='queued'`)
	if n, _ := e.svc.FailStalled(ctx, 30*time.Minute); n != 0 {
		t.Fatal("paused execution failed by the watchdog")
	}
}

func TestCrossUserIsolation(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	i, x := e.started("24h")
	id := uuid.MustParse(i.Id)
	other := e.other
	acc2 := e.email.add(other, "other@example.com", "active", time.Now())
	notFound := func(name string, err error) {
		t.Helper()
		if status.Code(mapErr(err)) != codes.NotFound {
			t.Errorf("%s: want NotFound, got %v", name, err)
		}
	}
	_, err := e.svc.GetInstance(ctx, other, id)
	notFound("GetInstance", err)
	_, err = e.svc.ConfigureHistoricalImport(ctx, other, id, acc2, "24h")
	notFound("ConfigureHistoricalImport", err)
	_, err = e.svc.StartTracking(ctx, other, id)
	notFound("StartTracking", err)
	for _, a := range []string{"pause", "resume", "disable"} {
		_, err = e.svc.SetStatus(ctx, other, id, a)
		notFound("SetStatus "+a, err)
	}
	_, err = e.svc.UpdateSchedule(ctx, other, id, 30)
	notFound("UpdateSchedule", err)
	_, err = e.svc.TriggerSync(ctx, other, id)
	notFound("TriggerSync", err)
	if l, _ := e.svc.ListInstances(ctx, other); len(l) != 0 {
		t.Errorf("ListInstances leaked %d", len(l))
	}
	if l, _ := e.svc.ListExecutions(ctx, other, id, 10); len(l) != 0 {
		t.Errorf("ListExecutions leaked %d", len(l))
	}
	if l, _ := e.svc.ListExecutions(ctx, e.user, id, 10); len(l) != 1 {
		t.Errorf("owner should see own execution: %d", len(l))
	}
	// the same through the gRPC adapter, and an instance of another user is never modified
	srv := &Server{S: e.svc}
	if _, err := srv.GetInstance(ctx, &pb.GetInstanceRequest{UserId: other.String(), InstanceId: i.Id}); status.Code(err) != codes.NotFound {
		t.Errorf("grpc GetInstance: %v", err)
	}
	if _, err := srv.GetInstance(ctx, &pb.GetInstanceRequest{UserId: "not-a-uuid", InstanceId: i.Id}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("grpc bad user id: %v", err)
	}
	// an event from another user naming this user's execution is ignored
	e.deliverAs(other, completed(x.Id, i.AccountId, "evil", "created"))
	e.deliverAs(other, progress(x.Id, i.Id, 50, true, "evil"))
	e.deliverAs(other, &eventsv1.SyncFailed{ExecutionId: x.Id, Reason: "evil", ReauthRequired: true})
	e.deliverAs(other, &eventsv1.AccountDisconnected{AccountId: i.AccountId})
	e.deliverAs(other, &eventsv1.AccountStatusChanged{AccountId: i.AccountId, Status: "revoked"})
	got := e.exec(x.Id)
	if got.Counters.Processed != 0 || got.Counters.Enqueued != 0 || got.Status != "queued" || e.inst(i.Id).Status != stActive {
		t.Fatalf("another user's events changed this user's data: %+v / %+v", got, e.inst(i.Id))
	}
	// the other user's instance is separate even for the same template
	oi, err := e.svc.ActivateOrchestrator(ctx, other, tmpl)
	if err != nil || oi.Id == i.Id {
		t.Fatalf("other user's instance: %+v %v", oi, err)
	}
}

func TestErrorMapping(t *testing.T) {
	for err, code := range map[error]codes.Code{
		ErrNotFound: codes.NotFound, ErrInvalid: codes.InvalidArgument, ErrNeedsReauth: codes.FailedPrecondition,
		ErrState: codes.FailedPrecondition, ErrUnavailable: codes.FailedPrecondition, ErrGateClosed: codes.FailedPrecondition,
		ErrConflict: codes.AlreadyExists,
	} {
		if status.Code(mapErr(err)) != code {
			t.Errorf("%v -> %v", err, status.Code(mapErr(err)))
		}
	}
	if status.Code(mapErr(context.Canceled)) != codes.Internal {
		t.Error("unknown errors must not leak")
	}
}

func TestGRPCAdapterOnboardingFlow(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	acc := e.account()
	i, err := e.srv.ActivateOrchestrator(ctx, &pb.ActivateOrchestratorRequest{UserId: e.user.String(), TemplateId: tmpl})
	if err != nil || i.Status != stAwaitingCfg {
		t.Fatalf("%v %+v", err, i)
	}
	i, err = e.srv.ConfigureHistoricalImport(ctx, &pb.ConfigureHistoricalImportRequest{UserId: e.user.String(), InstanceId: i.Id, AccountId: acc.String(), HistoryWindow: "now"})
	if err != nil || i.Status != stReady {
		t.Fatalf("%v %+v", err, i)
	}
	x, err := e.srv.StartTracking(ctx, &pb.StartTrackingRequest{UserId: e.user.String(), InstanceId: i.Id})
	if err != nil || x.Kind != "baseline" {
		t.Fatalf("%v %+v", err, x)
	}
	l, err := e.srv.ListExecutions(ctx, &pb.ListExecutionsRequest{UserId: e.user.String(), InstanceId: i.Id})
	if err != nil || len(l.Executions) != 1 {
		t.Fatalf("%v %+v", err, l)
	}
	ts, err := e.srv.ListTemplates(ctx, &pb.ListTemplatesRequest{})
	if err != nil || len(ts.Templates) != 4 {
		t.Fatalf("%v", err)
	}
	li, err := e.srv.ListInstances(ctx, &pb.ListInstancesRequest{UserId: e.user.String()})
	if err != nil || len(li.Instances) != 1 || li.Instances[0].LatestExecution == nil {
		t.Fatalf("%v %+v", err, li)
	}
}
