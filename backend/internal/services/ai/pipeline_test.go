package ai

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "orchhub/internal/gen/commonv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/ai/agent"
	"orchhub/internal/services/ai/aitest"
	"orchhub/internal/services/ai/extract"
	"orchhub/internal/services/ai/mcptools"
)

const (
	user = "11111111-1111-1111-1111-111111111111"
	inst = "33333333-3333-3333-3333-333333333333"
	acct = "44444444-4444-4444-4444-444444444444"
	exec = "55555555-5555-5555-5555-555555555555"

	secret = "ZEBRA-SECRET-BODY-TOKEN-7731"
)

type fx struct {
	t    *testing.T
	pool *pgxpool.Pool
	app  *aitest.App
	mail *aitest.Email
	p    *Pipeline
	ag   *countAgent
}

// countAgent wraps the real agent and counts runs.
type countAgent struct {
	inner Processor
	runs  int
	gate  error
	err   error
}

func (c *countAgent) Name() string { return c.inner.Name() }
func (c *countAgent) Ready() error { return c.gate }
func (c *countAgent) Run(ctx context.Context, r *mcptools.Run, m extract.Message) (*agent.Result, error) {
	c.runs++
	if c.err != nil {
		return nil, c.err
	}
	return c.inner.Run(ctx, r, m)
}

func msg(id, thread, from, subject, body string) *commonv1.EmailMessage {
	return &commonv1.EmailMessage{MessageId: id, ThreadId: thread, From: from, Subject: subject, Body: body,
		InternalDate: timestamppb.New(time.Now().Add(-48 * time.Hour))}
}

func newFx(t *testing.T, msgs ...*commonv1.EmailMessage) *fx {
	t.Helper()
	pool := pgtest.Pool(t, migrationsFS, "migrations")
	app := aitest.NewApp()
	caller, err := mcptools.Connect(context.Background(), mcptools.New(app))
	if err != nil {
		t.Fatal(err)
	}
	ca := &countAgent{inner: &agent.Agent{Model: &agent.Scripted{X: extract.Heuristic{}}, Tools: caller}}
	mail := aitest.NewEmail(msgs...)
	return &fx{t: t, pool: pool, app: app, mail: mail, ag: ca,
		p: &Pipeline{Pool: pool, Email: mail, Agent: ca, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}}
}

func (f *fx) send(eventID, messageID, thread, execution string, prefilter bool) error {
	env, err := events.NewScoped("email", user, "corr", events.Scope{InstanceID: inst, ExecutionID: execution}, &eventsv1.EmailDiscovered{
		ExecutionId: execution, AccountId: acct, AccountEmail: "me@example.com", MessageId: messageID, ThreadId: thread, Prefilter: prefilter, InstanceId: inst})
	if err != nil {
		f.t.Fatal(err)
	}
	env.EventId = eventID
	return f.p.Handle(context.Background(), env)
}

func (f *fx) emitted() []*eventsv1.Envelope {
	f.t.Helper()
	rows, err := f.pool.Query(context.Background(), `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventsv1.Envelope
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			f.t.Fatal(err)
		}
		e := &eventsv1.Envelope{}
		if err := proto.Unmarshal(b, e); err != nil {
			f.t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

// lifecycle returns the names of the emitted events.
func (f *fx) lifecycle() (started, completed, failed int, last proto.Message) {
	for _, e := range f.emitted() {
		switch m := events.Payload(e).(type) {
		case *eventsv1.EmailProcessingStarted:
			started++
		case *eventsv1.EmailProcessingCompleted:
			completed++
			last = m
		case *eventsv1.EmailProcessingFailed:
			failed++
			last = m
		}
	}
	return
}

func (f *fx) expect(started, completed, failed int) proto.Message {
	f.t.Helper()
	s, c, fl, last := f.lifecycle()
	if s != started || c != completed || fl != failed {
		f.t.Fatalf("lifecycle started/completed/failed = %d/%d/%d, want %d/%d/%d", s, c, fl, started, completed, failed)
	}
	return last
}

var confirm = func(id string) *commonv1.EmailMessage {
	return msg(id, "t-"+id, "Acme Recruiting <jobs@acme-example.com>", "Thank you for applying to Acme",
		"Thank you for applying for the Backend Software Engineer role at Acme. "+secret)
}

func TestCreatedLifecycleAndPersistence(t *testing.T) {
	f := newFx(t, confirm("m1"))
	if err := f.send(uuid.NewString(), "m1", "t-m1", exec, true); err != nil {
		t.Fatal(err)
	}
	c := f.expect(1, 1, 0).(*eventsv1.EmailProcessingCompleted)
	if c.Outcome != "created" || c.ApplicationId == "" || c.ExecutionId != exec || c.InstanceId != inst || c.ToolCalls == 0 {
		t.Fatalf("%+v", c)
	}
	for _, e := range f.emitted() {
		if e.ExecutionId != exec || e.OrchestratorInstanceId != inst || e.UserId != user {
			t.Fatalf("envelope scope: %+v", e)
		}
	}
	var status, outcome, app string
	f.pool.QueryRow(context.Background(), `SELECT status, outcome, application_id FROM processing_runs`).Scan(&status, &outcome, &app)
	if status != "completed" || outcome != "created" || app != c.ApplicationId {
		t.Fatalf("%s %s %s", status, outcome, app)
	}
	var n int
	f.pool.QueryRow(context.Background(), `SELECT count(*) FROM extraction_results WHERE user_id=$1`, user).Scan(&n)
	if n != 1 || f.app.Count(user) != 1 {
		t.Fatalf("extraction rows %d apps %d", n, f.app.Count(user))
	}
}

func TestNoEmailBodyIsPersistedAnywhere(t *testing.T) {
	f := newFx(t, confirm("m1"))
	if err := f.send(uuid.NewString(), "m1", "t-m1", exec, false); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`SELECT coalesce(string_agg(t::text,' '),'') FROM processing_runs t`,
		`SELECT coalesce(string_agg(t::text,' '),'') FROM extraction_results t`,
		`SELECT coalesce(string_agg(t::text,' '),'') FROM inbox t`,
		`SELECT coalesce(string_agg(encode(payload,'escape'),' '),'') FROM outbox`,
	} {
		var s string
		if err := f.pool.QueryRow(context.Background(), q).Scan(&s); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(s, secret) || strings.Contains(s, "Thank you for applying for") {
			t.Fatalf("email text persisted: %q", q)
		}
	}
}

func TestDuplicateEventAndDuplicateDeliveryAreNoOps(t *testing.T) {
	f := newFx(t, confirm("m1"))
	id := uuid.NewString()
	for i := 0; i < 2; i++ { // same event redelivered
		if err := f.send(id, "m1", "t-m1", exec, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.send(uuid.NewString(), "m1", "t-m1", exec, false); err != nil { // new event id, same execution
		t.Fatal(err)
	}
	// A re-drive (different event id) re-announces the recorded outcome so a lost EmailProcessingCompleted heals; the
	// model is not run again and nothing is created twice.
	f.expect(1, 2, 0)
	if f.ag.runs != 1 || f.app.Count(user) != 1 {
		t.Fatalf("runs=%d apps=%d", f.ag.runs, f.app.Count(user))
	}
	// the same re-driven event delivered again is a no-op
	again := uuid.NewString()
	for i := 0; i < 2; i++ {
		if err := f.send(again, "m1", "t-m1", exec, false); err != nil {
			t.Fatal(err)
		}
	}
	f.expect(1, 3, 0)
}

// A deliberate dead-letter replay re-runs a message that earlier ended as failed (own inbox key + attempt key), while
// the application tools stay idempotent.
func TestReplayReprocessesAFailedMessage(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.mail.Err = status.Error(codes.Unavailable, "down")
	id := uuid.NewString()
	last := f.send(id, "m1", "t-m1", exec, false)
	f.giveUp(t, id, "m1", exec, last)
	f.expect(1, 0, 1)
	f.mail.Err = nil
	env, _ := events.NewScoped("email", user, "corr", events.Scope{InstanceID: inst, ExecutionID: exec}, &eventsv1.EmailDiscovered{
		ExecutionId: exec, AccountId: acct, AccountEmail: "me@example.com", MessageId: "m1", ThreadId: "t-m1", InstanceId: inst})
	env.EventId = id
	ctx := kafkax.WithReplayID(context.Background(), "r1")
	if err := f.p.Handle(ctx, env); err != nil {
		t.Fatal(err)
	}
	if c := f.expect(2, 1, 1).(*eventsv1.EmailProcessingCompleted); c.Outcome != "created" || f.app.Count(user) != 1 {
		t.Fatalf("%+v apps=%d", c, f.app.Count(user))
	}
}

func TestRediscoveryInNewExecutionIsSettledWithoutDuplicates(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.send(uuid.NewString(), "m1", "t-m1", exec, false)
	r := f.app.Find(user, "Acme", "")
	v := r.App.Version
	if err := f.send(uuid.NewString(), "m1", "t-m1", "66666666-6666-6666-6666-666666666666", false); err != nil {
		t.Fatal(err)
	}
	c := f.expect(2, 2, 0).(*eventsv1.EmailProcessingCompleted)
	if c.Outcome != "no_change" || f.app.Count(user) != 1 || r.App.Version != v {
		t.Fatalf("%+v count=%d version %d->%d", c, f.app.Count(user), v, r.App.Version)
	}
}

func TestPrefilterSkipsTheModel(t *testing.T) {
	f := newFx(t, msg("m1", "t1", "News <news@example.com>", "Weekly newsletter", "Cooking tips and recipes."))
	if err := f.send(uuid.NewString(), "m1", "t1", exec, true); err != nil {
		t.Fatal(err)
	}
	c := f.expect(1, 1, 0).(*eventsv1.EmailProcessingCompleted)
	if c.Outcome != "irrelevant" || f.ag.runs != 0 {
		t.Fatalf("%+v runs=%d", c, f.ag.runs)
	}
}

func TestGateClosedFailsPermanentlyWithoutFetching(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.ag.gate = extract.ErrContentGate
	if err := f.send(uuid.NewString(), "m1", "t-m1", exec, false); err != nil {
		t.Fatal(err)
	}
	fl := f.expect(1, 0, 1).(*eventsv1.EmailProcessingFailed)
	if fl.Kind != "gate" || !fl.Permanent || f.mail.Calls != 0 || f.ag.runs != 0 {
		t.Fatalf("%+v calls=%d", fl, f.mail.Calls)
	}
}

func TestMessageGoneIsIrrelevantAndAuthFailureIsPermanent(t *testing.T) {
	f := newFx(t)
	if err := f.send(uuid.NewString(), "missing", "t", exec, false); err != nil {
		t.Fatal(err)
	}
	if c := f.expect(1, 1, 0).(*eventsv1.EmailProcessingCompleted); c.Outcome != "irrelevant" {
		t.Fatalf("%+v", c)
	}
	f.mail.Err = status.Error(codes.FailedPrecondition, "reauthorize")
	if err := f.send(uuid.NewString(), "m2", "t", exec, false); err != nil {
		t.Fatal(err)
	}
	fl := f.expect(2, 1, 1).(*eventsv1.EmailProcessingFailed)
	if fl.Kind != "provider" || !fl.Permanent {
		t.Fatalf("%+v", fl)
	}
}

func TestTransientErrorsRetryThenFail(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.mail.Err = status.Error(codes.Unavailable, "down")
	id := uuid.NewString()
	var last error
	for i := 1; i < 3; i++ { // the Kafka consumer owns the (durable) attempt counter; the pipeline just reports errors
		if last = f.send(id, "m1", "t-m1", exec, false); last == nil {
			t.Fatalf("attempt %d should ask for a retry", i)
		}
	}
	f.expect(1, 0, 0) // started once, still unsettled
	f.giveUp(t, id, "m1", exec, last)
	fl := f.expect(1, 0, 1).(*eventsv1.EmailProcessingFailed)
	if fl.Kind != "provider" || fl.Permanent {
		t.Fatalf("%+v", fl)
	}
	// a late redelivery of the settled event does nothing
	if err := f.send(id, "m1", "t-m1", exec, false); err != nil {
		t.Fatal(err)
	}
	f.expect(1, 0, 1)
}

func TestApplicationServiceOutageRetriesThenFailsAsApplication(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.app.Fail = errors.New("connection refused")
	id := uuid.NewString()
	var last error
	for i := 0; i < 2; i++ {
		if last = f.send(id, "m1", "t-m1", exec, false); last == nil {
			t.Fatal("want retry")
		}
	}
	f.giveUp(t, id, "m1", exec, last)
	fl := f.expect(1, 0, 1).(*eventsv1.EmailProcessingFailed)
	if fl.Kind != "application" || f.app.Count(user) != 0 {
		t.Fatalf("%+v", fl)
	}
	// the outage ends and the message is rediscovered by a new execution: it is processed normally
	f.app.Fail = nil
	if err := f.send(uuid.NewString(), "m1", "t-m1", "66666666-6666-6666-6666-666666666666", false); err != nil {
		t.Fatal(err)
	}
	if c := f.expect(2, 1, 1).(*eventsv1.EmailProcessingCompleted); c.Outcome != "created" {
		t.Fatalf("%+v", c)
	}
}

func TestPolicyViolationFailsPermanently(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.ag.err = agent.ErrPolicy
	if err := f.send(uuid.NewString(), "m1", "t-m1", exec, false); err != nil {
		t.Fatal(err)
	}
	if fl := f.expect(1, 0, 1).(*eventsv1.EmailProcessingFailed); fl.Kind != "policy" || !fl.Permanent {
		t.Fatalf("%+v", fl)
	}
}

func TestAmbiguousMailEndsInReviewOutcome(t *testing.T) {
	f := newFx(t,
		confirm("m1"),
		msg("m2", "t-fe", "Acme <jobs@acme-example.com>", "We received your application", "Thanks for applying for the Frontend Engineer role at Acme."),
		msg("m3", "t-x", "Acme <jobs@acme-example.com>", "Update on your application", "We are still reviewing your application at Acme."))
	for i, m := range []string{"m1", "m2", "m3"} {
		if err := f.send(uuid.NewString(), m, map[string]string{"m1": "t-m1", "m2": "t-fe", "m3": "t-x"}[m], exec, false); err != nil {
			t.Fatalf("%d: %v", i, err)
		}
	}
	c := f.expect(3, 3, 0).(*eventsv1.EmailProcessingCompleted)
	if c.Outcome != "review" || c.ReviewItemId == "" {
		t.Fatalf("%+v", c)
	}
}

func TestUserDataDeletion(t *testing.T) {
	f := newFx(t, confirm("m1"))
	f.send(uuid.NewString(), "m1", "t-m1", exec, false)
	env, _ := events.New("gateway", user, "c", &eventsv1.UserDataDeletionRequested{})
	if err := f.p.Handle(context.Background(), env); err != nil {
		t.Fatal(err)
	}
	for _, tb := range []string{"processing_runs", "extraction_results"} {
		var n int
		f.pool.QueryRow(context.Background(), `SELECT count(*) FROM `+tb).Scan(&n)
		if n != 0 {
			t.Fatalf("%s still has %d rows", tb, n)
		}
	}
}

// giveUp simulates the consumer's terminal hook after it exhausted its retries for the event.
func (f *fx) giveUp(t *testing.T, eventID, messageID, execution string, cause error) {
	t.Helper()
	env, err := events.NewScoped("email", user, "corr", events.Scope{InstanceID: inst, ExecutionID: execution}, &eventsv1.EmailDiscovered{
		ExecutionId: execution, AccountId: acct, AccountEmail: "me@example.com", MessageId: messageID, ThreadId: "t-" + messageID, InstanceId: inst})
	if err != nil {
		t.Fatal(err)
	}
	env.EventId = eventID
	if err := f.p.SettleTerminal(context.Background(), env, kafkax.Terminal{Kind: "exhausted", Cause: cause, Attempts: 3}); err != nil {
		t.Fatal(err)
	}
}
