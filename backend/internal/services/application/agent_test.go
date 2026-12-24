package application

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	pb "orchhub/internal/gen/applicationv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
)

func TestStagesMaySkipAndInterviewRoundTypeAreSeparate(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Backend Engineer", "APPLIED", t0)
	if a.Version != 1 || a.Status != "APPLIED" || a.InterviewRound != 0 {
		t.Fatalf("created: %+v", a)
	}
	// APPLIED -> INTERVIEW (skips screening/assessment), round + type are separate attributes of the status
	r, err := e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(),
		NewStatus: "INTERVIEW", InterviewRound: 2, InterviewType: "technical", EventTime: tp(t0.Add(time.Hour)), Evidence: e.evFor("m2", "th1", t0.Add(time.Hour)),
		Confidence: 0.8, ScheduledFor: tp(time.Now().Add(48 * time.Hour))})
	if err != nil || r.Outcome != "applied" || r.Application.Status != "INTERVIEW" || r.Application.InterviewRound != 2 || r.Application.InterviewType != "technical" || r.Application.Version != 2 {
		t.Fatalf("interview: %+v %v", r, err)
	}
	if r.Application.NextActionAt == nil {
		t.Fatal("scheduled_for should become the next action date")
	}
	// straight to FINAL_INTERVIEW without a round: the round of the previous stage is not carried over
	r = e.setStatus(a, "FINAL_INTERVIEW", t0.Add(2*time.Hour))
	if r.Application.Status != "FINAL_INTERVIEW" || r.Application.InterviewRound != 0 || r.Application.InterviewType != "" {
		t.Fatalf("final: %+v", r.Application)
	}
	// ASSESSMENT / OFFER / ACCEPTED are plain statuses; an unknown status is rejected
	e.setStatus(a, "OFFER", t0.Add(3*time.Hour))
	_, err = e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), NewStatus: "RECRUITER_OUTREACH"})
	wantCode(t, err, codes.InvalidArgument, "unknown status")
	d := e.get(a.Id)
	if len(d.Events) != 4 {
		t.Fatalf("history must be appended, got %d events", len(d.Events))
	}
	for _, ev := range d.Events {
		if ev.Actor != "ai" || ev.Confidence <= 0 || ev.Source.MessageId == "" {
			t.Fatalf("events carry actor/confidence/source: %+v", ev)
		}
	}
	// lower-case statuses are normalised
	if r = e.setStatusFor(e.user, a.Id, "accepted", t0.Add(4*time.Hour), nil); r.Application.Status != "ACCEPTED" {
		t.Fatalf("normalised status: %+v", r)
	}
}

func TestStaleEmailsNeverRevertStatusButHistoryIsKept(t *testing.T) {
	e := newEnv(t)
	a := e.create("Globex", "SRE", "APPLIED", t0)
	e.setStatus(a, "INTERVIEW", t0.Add(4*time.Hour))
	// an older "assessment" email delivered late
	r := e.setStatus(a, "ASSESSMENT", t0.Add(2*time.Hour))
	if r.Outcome != "recorded" || r.Application.Status != "INTERVIEW" {
		t.Fatalf("stale: %+v", r)
	}
	// a NEWER confirmation email ("thank you for applying") must not pull an interviewing application back to APPLIED
	r = e.setStatus(a, "APPLIED", t0.Add(6*time.Hour))
	if r.Outcome != "recorded" || r.Application.Status != "INTERVIEW" {
		t.Fatalf("applied over later stage: %+v", r)
	}
	d := e.get(a.Id)
	notApplied := 0
	for _, ev := range d.Events {
		if !ev.StatusApplied && ev.StatusTo != "" {
			notApplied++
		}
	}
	if notApplied != 2 || len(d.Events) != 4 {
		t.Fatalf("history must record stale events with status_applied=false: %d/%d", notApplied, len(d.Events))
	}
	// a genuinely newer status still applies (reopen after rejection is possible)
	e.setStatus(a, "REJECTED", t0.Add(8*time.Hour))
	if r = e.setStatus(a, "INTERVIEW", t0.Add(9*time.Hour)); r.Outcome != "applied" || r.Application.Status != "INTERVIEW" {
		t.Fatalf("newer event applies: %+v", r)
	}
}

func TestRejectionIsNeverInferredFromInactivity(t *testing.T) {
	e := newEnv(t)
	a := e.create("Initech", "Dev", "APPLIED", time.Now().Add(-200*24*time.Hour))
	e.create("Umbrella", "QA", "SCREENING", time.Now().Add(-120*24*time.Hour))
	// reading in every way must not change anything: no background path moves a status
	if _, err := e.srv.ListApplications(e.ctx(), &pb.ListApplicationsRequest{UserId: e.user.String()}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.srv.GetSummary(e.ctx(), &pb.GetSummaryRequest{UserId: e.user.String()}); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM job_applications WHERE status='REJECTED'`); n != 0 {
		t.Fatalf("inactivity must never produce REJECTED: %d", n)
	}
	if d := e.get(a.Id); d.Summary.Status != "APPLIED" || d.Summary.Version != 1 {
		t.Fatalf("%+v", d.Summary)
	}
	// code-level guarantee: REJECTED is only ever referenced as a value, never assigned from a timer or query
	files, _ := filepath.Glob("*.go")
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, _ := os.ReadFile(f)
		if f != "status.go" && strings.Contains(string(b), "StRejected") {
			t.Fatalf("%s references StRejected: no code path may choose REJECTED on its own", f)
		}
	}
}

func TestIdempotentReplay(t *testing.T) {
	e := newEnv(t)
	req := &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: "same-email", Company: "Acme", Role: "Dev",
		Status: "APPLIED", EventTime: tp(t0), Evidence: e.evFor("m1", "t1", t0), Confidence: 0.9}
	r1, err := e.srv.CreateApplication(e.ctx(), req)
	if err != nil || r1.Replayed || r1.Outcome != "created" {
		t.Fatalf("%+v %v", r1, err)
	}
	r2, err := e.srv.CreateApplication(e.ctx(), req)
	if err != nil || !r2.Replayed || r2.Application.Id != r1.Application.Id {
		t.Fatalf("replay: %+v %v", r2, err)
	}
	if e.count(`SELECT count(*) FROM job_applications`) != 1 || e.count(`SELECT count(*) FROM application_events`) != 1 || e.count(`SELECT count(*) FROM outbox`) != 1 {
		t.Fatal("a replay must not write anything")
	}
	// status update replay
	sreq := &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: r1.Application.Id, IdempotencyKey: "email-2", NewStatus: "INTERVIEW", EventTime: tp(t0.Add(time.Hour))}
	s1, _ := e.srv.UpdateApplicationStatus(e.ctx(), sreq)
	s2, err := e.srv.UpdateApplicationStatus(e.ctx(), sreq)
	if err != nil || !s2.Replayed || s2.EventId != s1.EventId || e.get(r1.Application.Id).Summary.Version != 2 {
		t.Fatalf("status replay: %+v %v", s2, err)
	}
	// same key for another operation is refused
	_, err = e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: r1.Application.Id, IdempotencyKey: "email-2", EventType: "note"})
	wantCode(t, err, codes.InvalidArgument, "key reused for another operation")
	_, err = e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), Company: "X", Status: "APPLIED"})
	wantCode(t, err, codes.InvalidArgument, "missing idempotency key")
	// concurrent duplicates of one key create exactly one application
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: "race", Company: "Race Inc",
				Status: "APPLIED", EventTime: tp(t0)})
		}()
	}
	wg.Wait()
	if n := e.count(`SELECT count(*) FROM job_applications WHERE company='Race Inc'`); n != 1 {
		t.Fatalf("concurrent duplicate deliveries created %d applications", n)
	}
}

func TestMultipleApplicationsAtOneCompanyAndCandidateRanking(t *testing.T) {
	e := newEnv(t)
	be := e.create("Acme, Inc.", "Backend Software Engineer", "APPLIED", t0)
	fe := e.create("Acme", "Frontend Engineer", "APPLIED", t0.Add(time.Hour))
	e.create("Globex", "Backend Software Engineer", "APPLIED", t0)
	e.createFor(e.user, "Acme", "", "APPLIED", t0.Add(2*time.Hour), "", "") // role unknown: still a separate application
	if e.count(`SELECT count(*) FROM job_applications WHERE company_norm='acme'`) != 3 {
		t.Fatal("several applications at one company are normal")
	}
	find := func(req *pb.FindApplicationsRequest) []*pb.Candidate {
		req.UserId, req.OrchestratorInstanceId = e.user.String(), e.inst.String()
		r, err := e.srv.FindApplications(e.ctx(), req)
		if err != nil {
			t.Fatal(err)
		}
		return r.Candidates
	}
	c := find(&pb.FindApplicationsRequest{Company: "ACME inc", Role: "Backend Software Engineer"})
	if len(c) != 3 || c[0].Application.Id != be.Id || c[0].Score != 0.9 || c[0].MatchBasis[0] != "company_role" {
		t.Fatalf("exact company+role must rank first: %+v", c)
	}
	if c[1].Score >= 0.9 {
		t.Fatalf("other positions must rank lower: %+v", c)
	}
	// no role in the email: every Acme application is plausible (the agent must ask for review, not guess)
	c = find(&pb.FindApplicationsRequest{Company: "Acme"})
	if len(c) != 3 || c[0].Score != 0.4 || c[2].Score != 0.4 {
		t.Fatalf("ambiguous: %+v", c)
	}
	// role only
	c = find(&pb.FindApplicationsRequest{Role: "Frontend Engineer"})
	if len(c) != 1 || c[0].Application.Id != fe.Id || c[0].MatchBasis[0] != "role_only" {
		t.Fatalf("role only: %+v", c)
	}
	// thread beats company: evidence thread attached to the frontend application
	e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: fe.Id, IdempotencyKey: e.key(), EventType: "follow_up",
		EventTime: tp(t0.Add(3 * time.Hour)), Evidence: e.evFor("m9", "thread-fe", t0.Add(3*time.Hour))})
	c = find(&pb.FindApplicationsRequest{Company: "Acme", Role: "Backend Software Engineer", ThreadIds: []string{"thread-fe"}})
	if c[0].Application.Id != fe.Id || c[0].Score != 0.95 || !contains(c[0].MatchBasis, "thread") {
		t.Fatalf("thread: %+v", c)
	}
	// nothing matches / other users' data never matches
	if c = find(&pb.FindApplicationsRequest{Company: "Nonexistent"}); len(c) != 0 {
		t.Fatalf("%+v", c)
	}
	// external job id is the strongest signal; created applications with the same id are deduplicated
	e.createFor(e.user, "Initech", "Dev", "APPLIED", t0, "", "REQ-77")
	if c = find(&pb.FindApplicationsRequest{ExternalJobId: "REQ-77", Company: "Other"}); len(c) != 1 || c[0].Score != 1 || c[0].MatchBasis[0] != "external_job_id" {
		t.Fatalf("external id: %+v", c)
	}
	dup, err := e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Company: "Initech",
		Status: "APPLIED", ExternalJobId: "REQ-77"})
	if err != nil || dup.Outcome != "noop" {
		t.Fatalf("same job id must not duplicate: %+v %v", dup, err)
	}
	// bounds: limit default 5, hard maximum 10
	for i := 0; i < 14; i++ {
		e.create("Hooli", "Engineer "+string(rune('A'+i)), "APPLIED", t0)
	}
	if c = find(&pb.FindApplicationsRequest{Company: "Hooli"}); len(c) != 5 {
		t.Fatalf("default limit: %d", len(c))
	}
	if c = find(&pb.FindApplicationsRequest{Company: "Hooli", Limit: 500}); len(c) != 10 {
		t.Fatalf("max limit: %d", len(c))
	}
	// the role stays NULL when unknown (never fabricated)
	var role *string
	e.pool.QueryRow(e.ctx(), `SELECT role FROM job_applications WHERE company='Acme' AND role IS NULL`).Scan(&role)
	if role != nil {
		t.Fatal("unknown role must be NULL")
	}
}

func TestFindApplicationsUsesIndexes(t *testing.T) {
	e := newEnv(t)
	if _, err := e.pool.Exec(e.ctx(), `INSERT INTO job_applications(id,user_id,orchestrator_instance_id,company,company_norm,role,role_norm,status,external_job_id)
		SELECT gen_random_uuid(), $1, $2, 'Company '||g, 'company '||g, 'Role', 'role', 'APPLIED', 'J'||g FROM generate_series(1,4000) g`, e.user, e.inst); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(e.ctx(), `ANALYZE job_applications`); err != nil {
		t.Fatal(err)
	}
	plan := func(sql string, args ...any) string {
		tx, _ := e.pool.Begin(e.ctx())
		defer tx.Rollback(e.ctx())
		var sb strings.Builder
		rows, err := tx.Query(e.ctx(), `EXPLAIN `+sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var l string
			rows.Scan(&l)
			sb.WriteString(l + "\n")
		}
		rows.Close()
		return sb.String()
	}
	for name, sql := range map[string]string{
		"company+role": `SELECT id, role_norm FROM job_applications WHERE user_id=$1 AND company_norm='company 7' ORDER BY last_activity_at DESC NULLS LAST, id LIMIT 25`,
		"external id":  `SELECT id FROM job_applications WHERE user_id=$1 AND external_job_id='J7' LIMIT 10`,
	} {
		if p := plan(sql, e.user); !strings.Contains(p, "Index") {
			t.Fatalf("%s lookup must use an index:\n%s", name, p)
		}
	}
}

func TestManualCorrectionsAreProtectedFromAutomation(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Dev", "APPLIED", t0)
	// optimistic concurrency on user corrections
	_, err := e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id, ExpectedVersion: 99, Company: strp("X")})
	wantCode(t, err, codes.Aborted, "stale version")
	_, err = e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id, Company: strp("X")})
	wantCode(t, err, codes.InvalidArgument, "version required")
	d, err := e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id, ExpectedVersion: 1, Status: strp("OFFER"), Role: strp("Staff Dev"),
		Notes: strp("called the recruiter"), RecruiterName: strp("Pat Recruiter"), RecruiterEmail: strp("pat@acme.test"), InterviewRound: i32p(3)})
	if err != nil || d.Summary.Status != "OFFER" || d.Summary.Role != "Staff Dev" || d.Summary.Version != 2 || d.Summary.RecruiterName != "Pat Recruiter" || d.Notes == "" {
		t.Fatalf("%+v %v", d, err)
	}
	for _, f := range []string{"status", "role", "notes", "recruiter", "interview_round"} {
		if !contains(d.ManualFields, f) {
			t.Fatalf("%s must be manual: %v", f, d.ManualFields)
		}
	}
	if d.Events[0].EventType != "correction" || d.Events[0].Actor != "user" || d.Events[0].Confidence != 1 || d.Events[0].StatusTo != "OFFER" {
		t.Fatalf("correction event: %+v", d.Events[0])
	}
	// a later AI email says REJECTED: recorded, not applied
	r := e.setStatus(a, "REJECTED", time.Now().Add(time.Minute))
	if r.Outcome != "recorded" || r.Application.Status != "OFFER" {
		t.Fatalf("manual status must survive: %+v", r)
	}
	// AI cannot overwrite the corrected interview round either
	e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), NewStatus: "OFFER", InterviewRound: 1,
		EventTime: tp(time.Now().Add(2 * time.Minute))})
	if got := e.get(a.Id).Summary; got.InterviewRound != 3 {
		t.Fatalf("round: %+v", got)
	}
	// releasing the field hands it back to automation
	cur := e.get(a.Id).Summary.Version
	if _, err := e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id, ExpectedVersion: cur, ReleaseManual: []string{"status"}}); err != nil {
		t.Fatal(err)
	}
	if r = e.setStatus(a, "REJECTED", time.Now().Add(3*time.Minute)); r.Outcome != "applied" || r.Application.Status != "REJECTED" {
		t.Fatalf("released: %+v", r)
	}
	_, err = e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id, ExpectedVersion: 1, ReleaseManual: []string{"bogus"}})
	wantCode(t, err, codes.InvalidArgument, "unknown manual field")
}

func TestConcurrentStatusUpdates(t *testing.T) {
	e := newEnv(t)
	// (1) compare-and-set: of N writers holding the same version exactly one wins, the rest get `conflict`
	a := e.create("Acme", "Dev", "APPLIED", t0)
	v := a.Version
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := map[string]int{}
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, err := e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key() + "c",
				NewStatus: "SCREENING", ExpectedVersion: &v, EventTime: tp(t0.Add(time.Hour + time.Duration(i)*time.Minute))})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			counts[r.Outcome]++
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	if counts["applied"] != 1 || counts["conflict"] != 9 || e.get(a.Id).Summary.Version != v+1 {
		t.Fatalf("CAS: %v", counts)
	}
	if e.count(`SELECT count(*) FROM application_events WHERE application_id=$1`, a.Id) != 2 {
		t.Fatal("conflicts must not write history")
	}
	// (2) no expected_version: writers are serialised by the row lock and ordered by event time, whatever the arrival order
	b := e.create("Globex", "Dev", "APPLIED", t0)
	stats := []string{"SCREENING", "ASSESSMENT", "INTERVIEW", "FINAL_INTERVIEW", "OFFER", "ACCEPTED"}
	for i, st := range stats {
		wg.Add(1)
		go func(i int, st string) {
			defer wg.Done()
			if _, err := e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: e.user.String(), ApplicationId: b.Id, IdempotencyKey: e.key() + "d",
				NewStatus: st, EventTime: tp(t0.Add(time.Duration(i+1) * time.Hour))}); err != nil {
				t.Error(err)
			}
		}(i, st)
	}
	wg.Wait()
	d := e.get(b.Id)
	if d.Summary.Status != "ACCEPTED" || len(d.Events) != 7 {
		t.Fatalf("latest event time must win regardless of arrival order: %s events=%d", d.Summary.Status, len(d.Events))
	}
	applied := 0
	for _, ev := range d.Events {
		if ev.StatusApplied {
			applied++
		}
	}
	if int64(applied-1) != d.Summary.Version-1 { // every applied status bumped the version once (creation is version 1)
		t.Fatalf("version %d vs applied transitions %d", d.Summary.Version, applied)
	}
}

func TestRecordEventTasksAndNextAction(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Dev", "ASSESSMENT", t0)
	due := time.Now().Add(72 * time.Hour).Truncate(time.Second)
	tk, err := e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "assessment_deadline",
		Title: "Complete the online assessment", DueAt: tp(due), DueKind: "explicit", Evidence: e.evFor("m5", "", t0)})
	if err != nil || tk.Outcome != "created" || tk.TaskId == "" || tk.Application.NextActionAt == nil || !tk.Application.NextActionAt.AsTime().Equal(due) || !tk.Application.ActionRequired {
		t.Fatalf("%+v %v", tk, err)
	}
	// the same task from another email is a no-op (deduplicated), an explicit new date updates it
	tk2, _ := e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "assessment_deadline",
		Title: "Complete the online assessment", DueKind: "none"})
	if tk2.Outcome != "noop" || tk2.TaskId != tk.TaskId {
		t.Fatalf("dedupe: %+v", tk2)
	}
	due2 := due.Add(24 * time.Hour)
	tk3, _ := e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "assessment_deadline",
		Title: "Complete the online assessment", DueAt: tp(due2), DueKind: "explicit"})
	if tk3.Outcome != "applied" || !tk3.Application.NextActionAt.AsTime().Equal(due2) {
		t.Fatalf("explicit date update: %+v", tk3)
	}
	// suggested tasks never count as deadlines/actions
	tk4, _ := e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "follow_up", Title: "Follow up",
		DueAt: tp(due.Add(240 * time.Hour)), DueKind: "suggested"})
	if tk4.Application.NextActionAt.AsTime().Equal(due.Add(240 * time.Hour)) {
		t.Fatal("suggested date must not become the next action")
	}
	_, err = e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "Bad Kind", Title: "x"})
	wantCode(t, err, codes.InvalidArgument, "kind")
	_, err = e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "other", Title: "x", DueKind: "explicit"})
	wantCode(t, err, codes.InvalidArgument, "explicit needs a date")
	// user edits survive later automation; tasks listable per application
	if _, err := e.srv.UpdateTask(e.ctx(), &pb.UpdateTaskRequest{UserId: e.user.String(), TaskId: tk.TaskId, Title: strp("My own title")}); err != nil {
		t.Fatal(err)
	}
	e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "assessment_deadline",
		Title: "Complete the online assessment", DueAt: tp(due.Add(500 * time.Hour)), DueKind: "explicit"})
	l, _ := e.srv.ListTasks(e.ctx(), &pb.ListTasksRequest{UserId: e.user.String(), ApplicationId: a.Id, Status: "open"})
	if len(l.Tasks) != 2 || l.Tasks[0].Title != "My own title" || !l.Tasks[0].DueAt.AsTime().Equal(due2) {
		t.Fatalf("tasks: %+v", l.Tasks)
	}
	if _, err := e.srv.UpdateTask(e.ctx(), &pb.UpdateTaskRequest{UserId: e.user.String(), TaskId: tk.TaskId, Status: strp("done")}); err != nil {
		t.Fatal(err)
	}
	// events: rescheduled interview keeps the status, updates the next action, records contacts
	r, err := e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), EventType: "interview_rescheduled",
		Summary: "moved to Friday", EventTime: tp(time.Now()), ScheduledFor: tp(due.Add(96 * time.Hour)), InterviewType: "technical", InterviewRound: 2, RecruiterName: "Sam", RecruiterEmail: "SAM@acme.test",
		Evidence: e.evFor("m6", "th", time.Now()), Confidence: 0.7})
	if err != nil || r.Outcome != "recorded" || r.Application.Status != "ASSESSMENT" || !r.Application.NextActionAt.AsTime().Equal(due.Add(96*time.Hour)) {
		t.Fatalf("%+v %v", r, err)
	}
	d := e.get(a.Id)
	if len(d.Contacts) != 1 || d.Contacts[0].Email != "sam@acme.test" || len(d.ThreadIds) != 1 || d.Events[0].EventType != "interview_rescheduled" || d.Events[0].InterviewRound != 2 {
		t.Fatalf("%+v", d)
	}
	_, err = e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), EventType: "Not Snake"})
	wantCode(t, err, codes.InvalidArgument, "event type")
	_, err = e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), EventType: "note", Confidence: 3})
	wantCode(t, err, codes.InvalidArgument, "confidence")
}

func TestEvidenceStoresReferencesOnly(t *testing.T) {
	e := newEnv(t)
	long := strings.Repeat("x", 5000)
	a := e.create("Acme", "Dev", "APPLIED", t0)
	e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), EventType: "note",
		Evidence: &pb.Evidence{SourceType: "email", MessageId: "m", Subject: long, Excerpt: long}})
	var sub, exc int
	e.pool.QueryRow(e.ctx(), `SELECT max(length(source_subject)), max(length(evidence_excerpt)) FROM application_events`).Scan(&sub, &exc)
	if sub != 200 || exc != 200 {
		t.Fatalf("subject/excerpt must be truncated to 200: %d %d", sub, exc)
	}
}

func TestReviewItemsCreateAndResolve(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Backend", "APPLIED", t0)
	b := e.create("Acme", "Frontend", "APPLIED", t0)
	other := e.createFor(uuidNew(), "Acme", "Backend", "APPLIED", t0, "", "")
	req := func(cands ...string) *pb.RequestManualReviewRequest {
		return &pb.RequestManualReviewRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Kind: "ambiguous_match", Reason: "two Acme roles",
			CandidateIds: cands, Evidence: e.evFor("mr", "th", t0.Add(5*time.Hour)), ProposedCompany: "Acme", ProposedStatus: "INTERVIEW"}
	}
	// candidates must be the user's own applications
	_, err := e.srv.RequestManualReview(e.ctx(), req(a.Id, other.Id))
	wantCode(t, err, codes.InvalidArgument, "foreign candidate")
	_, err = e.srv.RequestManualReview(e.ctx(), &pb.RequestManualReviewRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Kind: "bogus"})
	wantCode(t, err, codes.InvalidArgument, "kind")
	r1, err := e.srv.RequestManualReview(e.ctx(), req(a.Id, b.Id))
	if err != nil || r1.Outcome != "review_created" || r1.ReviewItemId == "" {
		t.Fatalf("%+v %v", r1, err)
	}
	r2, _ := e.srv.RequestManualReview(e.ctx(), req(a.Id))
	r3, _ := e.srv.RequestManualReview(e.ctx(), req())
	list, _ := e.srv.ListReviewItems(e.ctx(), &pb.ListReviewItemsRequest{UserId: e.user.String()})
	if len(list.Items) != 3 {
		t.Fatalf("%d", len(list.Items))
	}
	var first *pb.ReviewItem
	for _, it := range list.Items {
		if it.Id == r1.ReviewItemId {
			first = it
		}
	}
	if first == nil || len(first.Candidates) != 2 || first.Source.Subject == "" || first.ProposedStatus != "INTERVIEW" {
		t.Fatalf("%+v", first)
	}
	if sm, _ := e.srv.GetSummary(e.ctx(), &pb.GetSummaryRequest{UserId: e.user.String()}); sm.OpenReviews != 3 {
		t.Fatalf("summary open reviews: %+v", sm)
	}
	// link: the proposal is applied to the chosen application with the normal rules (actor user)
	_, err = e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r1.ReviewItemId, Action: "link"})
	wantCode(t, err, codes.InvalidArgument, "link needs an application")
	if _, err := e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r1.ReviewItemId, Action: "link", ApplicationId: b.Id}); err != nil {
		t.Fatal(err)
	}
	d := e.get(b.Id)
	if d.Summary.Status != "INTERVIEW" || d.Events[0].Actor != "user" || d.Events[0].EventType != "review_linked" {
		t.Fatalf("%+v", d.Events[0])
	}
	_, err = e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r1.ReviewItemId, Action: "dismiss"})
	wantCode(t, err, codes.FailedPrecondition, "already resolved")
	// create: a new application from the proposal
	before := e.count(`SELECT count(*) FROM job_applications`)
	if _, err := e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r2.ReviewItemId, Action: "create"}); err != nil {
		t.Fatal(err)
	}
	if e.count(`SELECT count(*) FROM job_applications`) != before+1 {
		t.Fatal("create must add an application")
	}
	// dismiss
	if _, err := e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r3.ReviewItemId, Action: "dismiss"}); err != nil {
		t.Fatal(err)
	}
	list, _ = e.srv.ListReviewItems(e.ctx(), &pb.ListReviewItemsRequest{UserId: e.user.String()})
	if len(list.Items) != 0 {
		t.Fatalf("resolved items leave the queue: %d", len(list.Items))
	}
	_, err = e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: e.user.String(), ReviewId: r3.ReviewItemId, Action: "explode"})
	wantCode(t, err, codes.InvalidArgument, "action")
	// deleting an application drops it from open reviews' candidates
	rn, _ := e.srv.RequestManualReview(e.ctx(), req(a.Id, b.Id))
	e.srv.DeleteApplication(e.ctx(), &pb.DeleteApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id})
	list, _ = e.srv.ListReviewItems(e.ctx(), &pb.ListReviewItemsRequest{UserId: e.user.String()})
	if len(list.Items) != 1 || list.Items[0].Id != rn.ReviewItemId || len(list.Items[0].Candidates) != 1 {
		t.Fatalf("%+v", list.Items)
	}
}

func TestEveryCommittedChangeEmitsAnEventWithInstanceScope(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Dev", "APPLIED", t0)
	e.setStatus(a, "INTERVIEW", t0.Add(time.Hour))
	e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), EventType: "note"})
	e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "other", Title: "t"})
	e.srv.RequestManualReview(e.ctx(), &pb.RequestManualReviewRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Kind: "low_confidence"})
	e.srv.DeleteApplication(e.ctx(), &pb.DeleteApplicationRequest{UserId: e.user.String(), ApplicationId: a.Id})
	var types, changes []string
	for _, env := range e.outboxEvents() {
		if env.UserId != e.user.String() || env.OrchestratorInstanceId != e.inst.String() || env.SchemaVersion != 1 || env.Producer != "application" {
			t.Fatalf("envelope context: %+v", env)
		}
		types = append(types, env.Type)
		if c, ok := events.Payload(env).(*eventsv1.ApplicationChanged); ok {
			changes = append(changes, c.Change)
		}
	}
	if strings.Join(changes, ",") != "created,status_changed,event_recorded,deleted" {
		t.Fatalf("changes: %v", changes)
	}
	if !contains(types, "ApplicationTaskChanged") || !contains(types, "ReviewQueueChanged") {
		t.Fatalf("types: %v", types)
	}
}

func TestCreateValidation(t *testing.T) {
	e := newEnv(t)
	base := func() *pb.CreateApplicationRequest {
		return &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Company: "Acme", Status: "APPLIED"}
	}
	for name, mut := range map[string]func(*pb.CreateApplicationRequest){
		"company":   func(r *pb.CreateApplicationRequest) { r.Company = "  " },
		"status":    func(r *pb.CreateApplicationRequest) { r.Status = "HIRED" },
		"user":      func(r *pb.CreateApplicationRequest) { r.UserId = "nope" },
		"instance":  func(r *pb.CreateApplicationRequest) { r.OrchestratorInstanceId = "" },
		"conf":      func(r *pb.CreateApplicationRequest) { r.Confidence = 1.5 },
		"actor":     func(r *pb.CreateApplicationRequest) { r.Actor = "robot" },
		"round":     func(r *pb.CreateApplicationRequest) { r.InterviewRound = -1 },
		"source id": func(r *pb.CreateApplicationRequest) { r.SourceAccountId = "x" },
	} {
		r := base()
		mut(r)
		_, err := e.srv.CreateApplication(e.ctx(), r)
		wantCode(t, err, codes.InvalidArgument, name)
	}
	if e.count(`SELECT count(*) FROM job_applications`) != 0 {
		t.Fatal("invalid requests must not write")
	}
}

func strp(s string) *string { return &s }
func i32p(i int32) *int32   { return &i }
func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func uuidNew() uuid.UUID { return uuid.New() }
