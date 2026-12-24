package application

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"

	pb "orchhub/internal/gen/applicationv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
)

// Every RPC is exercised by user B against user A's data: nothing is visible, nothing changes.
func TestCrossUserIsolationOnEveryRPC(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Dev", "APPLIED", t0)
	tk, _ := e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: e.user.String(), ApplicationId: a.Id, IdempotencyKey: e.key(), Kind: "other", Title: "mine"})
	rv, _ := e.srv.RequestManualReview(e.ctx(), &pb.RequestManualReviewRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Kind: "low_confidence"})
	b := uuid.New()
	bs := b.String()
	v1 := int64(1)

	lst, err := e.srv.ListApplications(e.ctx(), &pb.ListApplicationsRequest{UserId: bs})
	if err != nil || len(lst.Rows) != 0 || lst.Total != 0 {
		t.Fatalf("list: %+v %v", lst, err)
	}
	_, err = e.srv.GetApplication(e.ctx(), &pb.GetApplicationRequest{UserId: bs, ApplicationId: a.Id})
	wantCode(t, err, codes.NotFound, "get")
	_, err = e.srv.UpdateApplication(e.ctx(), &pb.UpdateApplicationRequest{UserId: bs, ApplicationId: a.Id, ExpectedVersion: 1, Company: strp("Hacked")})
	wantCode(t, err, codes.NotFound, "update")
	_, err = e.srv.DeleteApplication(e.ctx(), &pb.DeleteApplicationRequest{UserId: bs, ApplicationId: a.Id})
	wantCode(t, err, codes.NotFound, "delete")
	_, err = e.srv.ListEvents(e.ctx(), &pb.ListEventsRequest{UserId: bs, ApplicationId: a.Id})
	if code(err) != codes.NotFound {
		le, _ := e.srv.ListEvents(e.ctx(), &pb.ListEventsRequest{UserId: bs, ApplicationId: a.Id})
		if le != nil && len(le.Events) != 0 {
			t.Fatal("events leaked")
		}
	}
	lt, err := e.srv.ListTasks(e.ctx(), &pb.ListTasksRequest{UserId: bs})
	if err != nil || len(lt.Tasks) != 0 {
		t.Fatalf("tasks: %+v %v", lt, err)
	}
	_, err = e.srv.UpdateTask(e.ctx(), &pb.UpdateTaskRequest{UserId: bs, TaskId: tk.TaskId, Title: strp("x")})
	wantCode(t, err, codes.NotFound, "update task")
	sm, err := e.srv.GetSummary(e.ctx(), &pb.GetSummaryRequest{UserId: bs})
	if err != nil || sm.Total != 0 || sm.OpenReviews != 0 {
		t.Fatalf("summary: %+v %v", sm, err)
	}
	lr, err := e.srv.ListReviewItems(e.ctx(), &pb.ListReviewItemsRequest{UserId: bs})
	if err != nil || len(lr.Items) != 0 {
		t.Fatalf("reviews: %+v %v", lr, err)
	}
	_, err = e.srv.ResolveReview(e.ctx(), &pb.ResolveReviewRequest{UserId: bs, ReviewId: rv.ReviewItemId, Action: "dismiss"})
	wantCode(t, err, codes.NotFound, "resolve")
	fr, err := e.srv.FindApplications(e.ctx(), &pb.FindApplicationsRequest{UserId: bs, OrchestratorInstanceId: e.inst.String(), Company: "Acme"})
	if err != nil || len(fr.Candidates) != 0 {
		t.Fatalf("find: %+v %v", fr, err)
	}
	_, err = e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: bs, ApplicationId: a.Id, IdempotencyKey: "b1", NewStatus: "REJECTED", ExpectedVersion: &v1})
	wantCode(t, err, codes.NotFound, "agent status")
	_, err = e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: bs, ApplicationId: a.Id, IdempotencyKey: "b2", EventType: "note"})
	wantCode(t, err, codes.NotFound, "agent event")
	_, err = e.srv.CreateApplicationTask(e.ctx(), &pb.CreateApplicationTaskRequest{UserId: bs, ApplicationId: a.Id, IdempotencyKey: "b3", Kind: "other", Title: "x"})
	wantCode(t, err, codes.NotFound, "agent task")
	_, err = e.srv.RequestManualReview(e.ctx(), &pb.RequestManualReviewRequest{UserId: bs, OrchestratorInstanceId: e.inst.String(), IdempotencyKey: "b4", Kind: "ambiguous_match", CandidateIds: []string{a.Id}})
	wantCode(t, err, codes.InvalidArgument, "foreign candidate")

	// same idempotency key under a different user is a different operation
	if _, err := e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: bs, OrchestratorInstanceId: e.inst.String(), IdempotencyKey: "shared", Company: "B Corp", Status: "APPLIED"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: "shared", Company: "A Corp", Status: "APPLIED"}); err != nil {
		t.Fatal(err)
	}

	// deleting B's data must not touch A's
	if _, err := e.srv.DeleteUserData(e.ctx(), &pb.DeleteUserDataRequest{UserId: bs}); err != nil {
		t.Fatal(err)
	}
	if got := e.get(a.Id).Summary; got.Company != "Acme" || got.Version != 1 {
		t.Fatalf("A's data changed: %+v", got)
	}
	if e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, e.user) != 2 || e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, b) != 0 {
		t.Fatal("deletion scope")
	}
	if e.count(`SELECT count(*) FROM review_items WHERE user_id=$1`, e.user) != 1 || e.count(`SELECT count(*) FROM application_tasks WHERE user_id=$1`, e.user) != 1 {
		t.Fatal("A's tasks/reviews must survive")
	}
	// missing user id is refused everywhere
	_, err = e.srv.ListApplications(e.ctx(), &pb.ListApplicationsRequest{})
	wantCode(t, err, codes.InvalidArgument, "no user")
}

func TestDeleteUserDataPerAccountAndAll(t *testing.T) {
	e := newEnv(t)
	acct2 := uuid.New()
	e.create("Acme", "Dev", "APPLIED", t0)
	other, _ := e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Company: "Globex",
		Status: "APPLIED", SourceAccountId: acct2.String(), SourceAccountEmail: "two@example.com"})
	if _, err := e.srv.DeleteUserData(e.ctx(), &pb.DeleteUserDataRequest{UserId: e.user.String(), AccountId: e.acct.String()}); err != nil {
		t.Fatal(err)
	}
	if n := e.count(`SELECT count(*) FROM job_applications`); n != 1 {
		t.Fatalf("only the disconnected account's applications go: %d", n)
	}
	if e.get(other.Application.Id).Summary.Company != "Globex" {
		t.Fatal("other account lost")
	}
	if _, err := e.srv.DeleteUserData(e.ctx(), &pb.DeleteUserDataRequest{UserId: e.user.String()}); err != nil {
		t.Fatal(err)
	}
	for _, tb := range []string{"job_applications", "application_events", "application_tasks", "application_contacts", "review_items", "idempotency_keys"} {
		if n := e.count(`SELECT count(*) FROM ` + tb); n != 0 {
			t.Fatalf("%s: %d rows left", tb, n)
		}
	}
}

func TestDeletionEventHandlers(t *testing.T) {
	e := newEnv(t)
	h := &Handlers{Pool: e.pool}
	acct2 := uuid.New()
	e.create("Acme", "Dev", "APPLIED", t0)
	e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: e.user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: e.key(), Company: "Globex",
		Status: "APPLIED", SourceAccountId: acct2.String()})
	otherUser := uuid.New()
	e.createFor(otherUser, "Initech", "Dev", "APPLIED", t0, "", "")

	mk := func(user string, payload interface{}) *eventsv1.Envelope {
		var env *eventsv1.Envelope
		var err error
		switch p := payload.(type) {
		case *eventsv1.AccountDisconnected:
			env, err = events.New("email", user, "c", p)
		case *eventsv1.UserDataDeletionRequested:
			env, err = events.New("gateway", user, "c", p)
		case *eventsv1.SyncStateChanged:
			env, err = events.New("orchestration", user, "c", p)
		}
		if err != nil {
			t.Fatal(err)
		}
		return env
	}
	// unrelated events and "keep data" disconnects are ignored
	if err := h.Handle(e.ctx(), mk(e.user.String(), &eventsv1.SyncStateChanged{Status: "completed"})); err != nil {
		t.Fatal(err)
	}
	if err := h.Handle(e.ctx(), mk(e.user.String(), &eventsv1.AccountDisconnected{AccountId: e.acct.String(), DeleteData: false})); err != nil {
		t.Fatal(err)
	}
	if e.count(`SELECT count(*) FROM job_applications`) != 3 {
		t.Fatal("nothing should be deleted yet")
	}
	// delete_data=true removes only that account's applications and announces the deletions
	del := mk(e.user.String(), &eventsv1.AccountDisconnected{AccountId: e.acct.String(), DeleteData: true})
	if err := h.Handle(e.ctx(), del); err != nil {
		t.Fatal(err)
	}
	if e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, e.user) != 1 || e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, otherUser) != 1 {
		t.Fatal("scope of account deletion")
	}
	deleted := 0
	for _, env := range e.outboxEvents() {
		if c, ok := events.Payload(env).(*eventsv1.ApplicationChanged); ok && c.Change == "deleted" {
			deleted++
		}
	}
	if deleted != 1 {
		t.Fatalf("deleted events: %d", deleted)
	}
	// duplicate delivery of the same event is a no-op (inbox), even after new data arrives for that account
	e.create("Acme2", "Dev", "APPLIED", t0)
	if err := h.Handle(e.ctx(), del); err != nil {
		t.Fatal(err)
	}
	if e.count(`SELECT count(*) FROM job_applications WHERE company='Acme2'`) != 1 {
		t.Fatal("duplicate event must not delete again")
	}
	// user deletion removes everything of that user only
	if err := h.Handle(e.ctx(), mk(e.user.String(), &eventsv1.UserDataDeletionRequested{})); err != nil {
		t.Fatal(err)
	}
	if e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, e.user) != 0 || e.count(`SELECT count(*) FROM job_applications WHERE user_id=$1`, otherUser) != 1 {
		t.Fatal("user deletion scope")
	}
	// malformed user id is a permanent failure (goes to DLQ), not a retry loop
	bad := mk("not-a-uuid", &eventsv1.UserDataDeletionRequested{})
	if err := h.Handle(e.ctx(), bad); err == nil {
		t.Fatal("expected error")
	}
	_ = time.Now
}
