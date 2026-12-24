package application

import (
	"testing"
	"time"

	pb "orchhub/internal/gen/applicationv1"
)

func seed5000(t *testing.T, e *env) {
	t.Helper()
	_, err := e.pool.Exec(e.ctx(), `
	INSERT INTO job_applications(id,user_id,orchestrator_instance_id,company,company_norm,role,role_norm,status,application_date,last_activity_at)
	SELECT gen_random_uuid(), $1, $2, 'Company '||g, 'company '||g, 'Role '||(g%7), 'role '||(g%7),
	  (ARRAY['APPLIED','ASSESSMENT','SCREENING','INTERVIEW','FINAL_INTERVIEW','OFFER','REJECTED','WITHDRAWN','ACCEPTED','APPLIED'])[1+(g%10)],
	  now() - (g||' hours')::interval, now() - (g||' minutes')::interval
	FROM generate_series(1,5000) g`, e.user, e.inst)
	if err != nil {
		t.Fatal(err)
	}
}

func TestListFilterSortPaginate(t *testing.T) {
	e := newEnv(t)
	seed5000(t, e)
	start := time.Now()
	list := func(f *pb.Filter, s *pb.Sort, page, size int32) *pb.ListApplicationsResponse {
		r, err := e.srv.ListApplications(e.ctx(), &pb.ListApplicationsRequest{UserId: e.user.String(), Filter: f, Sort: s, Page: page, PageSize: size})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	all := list(nil, nil, 1, 20)
	if all.Total != 5000 || len(all.Rows) != 20 {
		t.Fatalf("%d/%d", all.Total, len(all.Rows))
	}
	if capped := list(nil, nil, 1, 100000); len(capped.Rows) != 50 || capped.PageSize != 50 {
		t.Fatalf("page size must be capped: %d", len(capped.Rows))
	}
	// stable paging: no duplicates or gaps across pages, even with ties in the sort column
	seen := map[string]bool{}
	for p := int32(1); p <= 5; p++ {
		for _, r := range list(nil, &pb.Sort{Field: "status"}, p, 50).Rows {
			if seen[r.Id] {
				t.Fatalf("duplicate across pages: %s", r.Id)
			}
			seen[r.Id] = true
		}
	}
	if len(seen) != 250 {
		t.Fatal(len(seen))
	}
	// hide closed
	open := list(&pb.Filter{HideClosed: true}, nil, 1, 10)
	if open.Total != 3500 {
		t.Fatalf("hide closed: %d", open.Total)
	}
	if only := list(&pb.Filter{Statuses: []string{"OFFER"}}, nil, 1, 10); only.Total != 500 {
		t.Fatalf("status filter: %d", only.Total)
	}
	if ex := list(&pb.Filter{ExcludeStatuses: []string{"APPLIED"}}, nil, 1, 10); ex.Total != 4000 {
		t.Fatalf("exclude: %d", ex.Total)
	}
	// sort direction
	asc := list(nil, &pb.Sort{Field: "company"}, 1, 5)
	desc := list(nil, &pb.Sort{Field: "company", Desc: true}, 1, 5)
	if asc.Rows[0].Company == desc.Rows[0].Company {
		t.Fatal("direction ignored")
	}
	// unknown sort falls back instead of reaching SQL
	if r := list(nil, &pb.Sort{Field: "1; DROP TABLE job_applications"}, 1, 5); len(r.Rows) != 5 {
		t.Fatal("fallback sort")
	}
	if e.count(`SELECT count(*) FROM job_applications`) != 5000 {
		t.Fatal("table damaged")
	}
	// search + wildcard escaping: % and _ are literals
	if r := list(&pb.Filter{Search: "Company 4999"}, nil, 1, 10); r.Total != 1 {
		t.Fatalf("search: %d", r.Total)
	}
	if r := list(&pb.Filter{Company: "%"}, nil, 1, 10); r.Total != 0 {
		t.Fatalf("wildcard must be escaped: %d", r.Total)
	}
	if r := list(&pb.Filter{Company: "Company_1"}, nil, 1, 10); r.Total != 0 {
		t.Fatalf("underscore must be escaped: %d", r.Total)
	}
	sm, err := e.srv.GetSummary(e.ctx(), &pb.GetSummaryRequest{UserId: e.user.String()})
	if err != nil || sm.Total != 5000 || sm.ByStatus["OFFER"] != 500 || sm.ByStatus["APPLIED"] != 1000 {
		t.Fatalf("summary: %+v %v", sm, err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("too slow: %s", d)
	}
}

func TestSummaryUpcomingAndActionRequired(t *testing.T) {
	e := newEnv(t)
	a := e.create("Acme", "Dev", "INTERVIEW", t0)
	b := e.create("Globex", "Dev", "ASSESSMENT", t0)
	c := e.create("Initech", "Dev", "INTERVIEW", t0)
	soon, past := time.Now().Add(24*time.Hour), time.Now().Add(-24*time.Hour)
	for _, x := range []struct {
		id string
		at time.Time
	}{{a.Id, soon}, {b.Id, soon}, {c.Id, past}} {
		if _, err := e.srv.RecordApplicationEvent(e.ctx(), &pb.RecordApplicationEventRequest{UserId: e.user.String(), ApplicationId: x.id, IdempotencyKey: e.key(), EventType: "scheduled", ScheduledFor: tp(x.at)}); err != nil {
			t.Fatal(err)
		}
	}
	sm, _ := e.srv.GetSummary(e.ctx(), &pb.GetSummaryRequest{UserId: e.user.String()})
	if sm.Total != 3 || sm.UpcomingInterviews != 1 || sm.UpcomingAssessments != 1 || sm.ByStatus["INTERVIEW"] != 2 {
		t.Fatalf("%+v", sm)
	}
}
