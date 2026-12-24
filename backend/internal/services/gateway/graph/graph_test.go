package graph_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	applicationv1 "orchhub/internal/gen/applicationv1"
	commonv1 "orchhub/internal/gen/commonv1"
	emailv1 "orchhub/internal/gen/emailv1"
	orchestrationv1 "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/services/gateway/auth"
	"orchhub/internal/services/gateway/graph"
)

// ---- fakes: multi-tenant, enforcing user_id exactly like the real services (foreign ids are NOT_FOUND) ----

type fakeApp struct {
	applicationv1.ApplicationServiceClient
	apps      map[string]*applicationv1.Application // id -> app
	owner     map[string]string                     // id -> user
	lastList  *applicationv1.ListApplicationsRequest
	lastUpd   *applicationv1.UpdateApplicationRequest
	lastRes   *applicationv1.ResolveReviewRequest
	conflict  bool
	unavail   bool
	tasksSeen []string
}

func newFakeApp() *fakeApp {
	return &fakeApp{apps: map[string]*applicationv1.Application{}, owner: map[string]string{}}
}

func (f *fakeApp) add(user, company string) string {
	id := uuid.NewString()
	f.apps[id] = &applicationv1.Application{Id: id, Company: company, Status: "INTERVIEW", InterviewRound: 2, InterviewType: "technical",
		Version: 3, OrchestratorInstanceId: uuid.NewString(), LastActivityAt: timestamppb.Now(), SourceAccountEmail: user + "@example.com"}
	f.owner[id] = user
	return id
}

func (f *fakeApp) mine(user, id string) (*applicationv1.Application, error) {
	a, ok := f.apps[id]
	if !ok || f.owner[id] != user {
		return nil, status.Error(codes.NotFound, "application not found")
	}
	return a, nil
}

func (f *fakeApp) ListApplications(_ context.Context, in *applicationv1.ListApplicationsRequest, _ ...grpc.CallOption) (*applicationv1.ListApplicationsResponse, error) {
	if f.unavail {
		return nil, status.Error(codes.Unavailable, "dial tcp 10.0.0.5:9000: connection refused")
	}
	f.lastList = in
	var rows []*applicationv1.Application
	for id, a := range f.apps {
		if f.owner[id] == in.UserId {
			rows = append(rows, a)
		}
	}
	return &applicationv1.ListApplicationsResponse{Rows: rows, Total: 250, Page: in.Page, PageSize: in.PageSize}, nil
}
func (f *fakeApp) GetApplication(_ context.Context, in *applicationv1.GetApplicationRequest, _ ...grpc.CallOption) (*applicationv1.ApplicationDetail, error) {
	a, err := f.mine(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	return &applicationv1.ApplicationDetail{Summary: a, Notes: "n", ManualFields: []string{"role"},
		Tasks:    []*applicationv1.Task{{Id: "t1", ApplicationId: a.Id, Company: a.Company, Kind: "interview", Title: "Prep", DueKind: "explicit", Status: "open"}},
		Contacts: []*applicationv1.Contact{{Id: "c1", Name: "R", Email: "r@x", Role: "recruiter"}}}, nil
}
func (f *fakeApp) UpdateApplication(_ context.Context, in *applicationv1.UpdateApplicationRequest, _ ...grpc.CallOption) (*applicationv1.ApplicationDetail, error) {
	f.lastUpd = in
	a, err := f.mine(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	if f.conflict || in.ExpectedVersion != a.Version {
		return nil, status.Error(codes.Aborted, "version conflict: the application was modified")
	}
	return &applicationv1.ApplicationDetail{Summary: a}, nil
}
func (f *fakeApp) DeleteApplication(_ context.Context, in *applicationv1.DeleteApplicationRequest, _ ...grpc.CallOption) (*applicationv1.DeleteApplicationResponse, error) {
	if _, err := f.mine(in.UserId, in.ApplicationId); err != nil {
		return nil, err
	}
	return &applicationv1.DeleteApplicationResponse{}, nil
}
func (f *fakeApp) ListEvents(_ context.Context, in *applicationv1.ListEventsRequest, _ ...grpc.CallOption) (*applicationv1.ListEventsResponse, error) {
	if _, err := f.mine(in.UserId, in.ApplicationId); err != nil {
		return nil, err
	}
	return &applicationv1.ListEventsResponse{Events: []*applicationv1.ApplicationEvent{{Id: "e1", EventType: "status_changed", StatusFrom: "APPLIED", StatusTo: "INTERVIEW",
		InterviewRound: 2, OccurredAt: timestamppb.Now(), Confidence: 0.9, Actor: "ai", StatusApplied: true,
		Source: &applicationv1.Evidence{SourceType: "email", MessageId: "m1", Subject: "Interview"}}}}, nil
}
func (f *fakeApp) ListTasks(_ context.Context, in *applicationv1.ListTasksRequest, _ ...grpc.CallOption) (*applicationv1.ListTasksResponse, error) {
	f.tasksSeen = append(f.tasksSeen, in.UserId)
	var out []*applicationv1.Task
	for id := range f.apps {
		if f.owner[id] == in.UserId && (in.ApplicationId == "" || in.ApplicationId == id) {
			out = append(out, &applicationv1.Task{Id: "t-" + id, ApplicationId: id, Title: "x", DueKind: "none", Status: "open"})
		}
	}
	return &applicationv1.ListTasksResponse{Tasks: out}, nil
}
func (f *fakeApp) UpdateTask(context.Context, *applicationv1.UpdateTaskRequest, ...grpc.CallOption) (*applicationv1.UpdateTaskResponse, error) {
	return &applicationv1.UpdateTaskResponse{}, nil
}
func (f *fakeApp) GetSummary(_ context.Context, in *applicationv1.GetSummaryRequest, _ ...grpc.CallOption) (*applicationv1.Summary, error) {
	n := int32(0)
	for id := range f.apps {
		if f.owner[id] == in.UserId {
			n++
		}
	}
	return &applicationv1.Summary{Total: n, ByStatus: map[string]int32{"REJECTED": 4, "INTERVIEW": n}, OpenReviews: 2}, nil
}
func (f *fakeApp) ListReviewItems(_ context.Context, in *applicationv1.ListReviewItemsRequest, _ ...grpc.CallOption) (*applicationv1.ListReviewItemsResponse, error) {
	return &applicationv1.ListReviewItemsResponse{Items: []*applicationv1.ReviewItem{{Id: uuid.NewString(), Kind: "ambiguous_match", Reason: "two Acme roles",
		ProposedCompany: "Acme", ProposedStatus: "INTERVIEW", CreatedAt: timestamppb.Now(), Candidates: []*applicationv1.Application{{Id: "c1", Company: "Acme", Status: "APPLIED"}}}}}, nil
}
func (f *fakeApp) ResolveReview(_ context.Context, in *applicationv1.ResolveReviewRequest, _ ...grpc.CallOption) (*applicationv1.ResolveReviewResponse, error) {
	f.lastRes = in
	return &applicationv1.ResolveReviewResponse{}, nil
}

type fakeOrch struct {
	orchestrationv1.OrchestrationServiceClient
	instances map[string]*orchestrationv1.Instance // by template per user: user|template -> instance
	owner     map[string]string                    // instance id -> user
	activated int
	lastCfg   *orchestrationv1.ConfigureHistoricalImportRequest
	lastSet   *orchestrationv1.SetInstanceStatusRequest
}

func newFakeOrch() *fakeOrch {
	return &fakeOrch{instances: map[string]*orchestrationv1.Instance{}, owner: map[string]string{}}
}

func (f *fakeOrch) ListTemplates(context.Context, *orchestrationv1.ListTemplatesRequest, ...grpc.CallOption) (*orchestrationv1.ListTemplatesResponse, error) {
	return &orchestrationv1.ListTemplatesResponse{Templates: []*orchestrationv1.Template{
		{Id: "job-application", Name: "Job Application Tracking", Availability: "available", Icon: "briefcase", RequiredIntegrations: []string{"gmail"}},
		{Id: "customer-tracking", Name: "Customer Tracking", Availability: "coming_soon"}}}, nil
}
func (f *fakeOrch) ActivateOrchestrator(_ context.Context, in *orchestrationv1.ActivateOrchestratorRequest, _ ...grpc.CallOption) (*orchestrationv1.Instance, error) {
	f.activated++
	k := in.UserId + "|" + in.TemplateId
	if i, ok := f.instances[k]; ok { // idempotent get-or-create
		return i, nil
	}
	i := &orchestrationv1.Instance{Id: uuid.NewString(), TemplateId: in.TemplateId, Name: "Job Application Tracking", Status: "awaiting_integration"}
	f.instances[k], f.owner[i.Id] = i, in.UserId
	return i, nil
}
func (f *fakeOrch) ListInstances(_ context.Context, in *orchestrationv1.ListInstancesRequest, _ ...grpc.CallOption) (*orchestrationv1.ListInstancesResponse, error) {
	var out []*orchestrationv1.Instance
	for id, u := range f.owner {
		if u == in.UserId {
			for _, i := range f.instances {
				if i.Id == id {
					out = append(out, i)
				}
			}
		}
	}
	return &orchestrationv1.ListInstancesResponse{Instances: out}, nil
}
func (f *fakeOrch) GetInstance(_ context.Context, in *orchestrationv1.GetInstanceRequest, _ ...grpc.CallOption) (*orchestrationv1.Instance, error) {
	if f.owner[in.InstanceId] != in.UserId {
		return nil, status.Error(codes.NotFound, "instance not found")
	}
	for _, i := range f.instances {
		if i.Id == in.InstanceId {
			return i, nil
		}
	}
	return nil, status.Error(codes.NotFound, "instance not found")
}
func (f *fakeOrch) ConfigureHistoricalImport(_ context.Context, in *orchestrationv1.ConfigureHistoricalImportRequest, _ ...grpc.CallOption) (*orchestrationv1.Instance, error) {
	f.lastCfg = in
	i, err := f.GetInstance(nil, &orchestrationv1.GetInstanceRequest{UserId: in.UserId, InstanceId: in.InstanceId})
	if err != nil {
		return nil, err
	}
	i.AccountId, i.HistoryWindow, i.Status = in.AccountId, in.HistoryWindow, "ready"
	return i, nil
}
func (f *fakeOrch) StartTracking(_ context.Context, in *orchestrationv1.StartTrackingRequest, _ ...grpc.CallOption) (*orchestrationv1.Execution, error) {
	if f.owner[in.InstanceId] != in.UserId {
		return nil, status.Error(codes.NotFound, "instance not found")
	}
	return &orchestrationv1.Execution{Id: uuid.NewString(), InstanceId: in.InstanceId, Kind: "backfill", Status: "queued",
		Counters: &commonv1.SyncCounters{Discovered: 3, AppsCreated: 1}, CorrelationId: "c", CreatedAt: timestamppb.Now()}, nil
}
func (f *fakeOrch) SetInstanceStatus(_ context.Context, in *orchestrationv1.SetInstanceStatusRequest, _ ...grpc.CallOption) (*orchestrationv1.Instance, error) {
	f.lastSet = in
	return f.GetInstance(nil, &orchestrationv1.GetInstanceRequest{UserId: in.UserId, InstanceId: in.InstanceId})
}
func (f *fakeOrch) ListExecutions(_ context.Context, in *orchestrationv1.ListExecutionsRequest, _ ...grpc.CallOption) (*orchestrationv1.ListExecutionsResponse, error) {
	if f.owner[in.InstanceId] != in.UserId {
		return nil, status.Error(codes.NotFound, "instance not found")
	}
	return &orchestrationv1.ListExecutionsResponse{Executions: []*orchestrationv1.Execution{{Id: "x1", Kind: "backfill", Status: "completed", CorrelationId: "c", CreatedAt: timestamppb.Now()}}}, nil
}

type fakeEmail struct {
	emailv1.EmailIntegrationServiceClient
	accounts map[string]*emailv1.Account
	owner    map[string]string
	lastDisc *emailv1.DisconnectAccountRequest
}

func (f *fakeEmail) ListAccounts(_ context.Context, in *emailv1.ListAccountsRequest, _ ...grpc.CallOption) (*emailv1.ListAccountsResponse, error) {
	var out []*emailv1.Account
	for id, a := range f.accounts {
		if f.owner[id] == in.UserId {
			out = append(out, a)
		}
	}
	return &emailv1.ListAccountsResponse{Accounts: out}, nil
}
func (f *fakeEmail) GetAccount(_ context.Context, in *emailv1.GetAccountRequest, _ ...grpc.CallOption) (*emailv1.Account, error) {
	a, ok := f.accounts[in.AccountId]
	if !ok || f.owner[in.AccountId] != in.UserId {
		return nil, status.Error(codes.NotFound, "account not found")
	}
	return a, nil
}
func (f *fakeEmail) DisconnectAccount(_ context.Context, in *emailv1.DisconnectAccountRequest, _ ...grpc.CallOption) (*emailv1.DisconnectAccountResponse, error) {
	f.lastDisc = in
	if f.owner[in.AccountId] != in.UserId {
		return nil, status.Error(codes.NotFound, "account not found")
	}
	return &emailv1.DisconnectAccountResponse{}, nil
}

type fakeUsers struct{ erased uuid.UUID }

func (fakeUsers) User(_ context.Context, id uuid.UUID) (auth.UserInfo, error) {
	return auth.UserInfo{ID: id, Email: "a@example.com", DisplayName: "Ada"}, nil
}
func (f *fakeUsers) EraseUser(_ context.Context, id uuid.UUID) error { f.erased = id; return nil }

type harness struct {
	app   *fakeApp
	orch  *fakeOrch
	email *fakeEmail
	users *fakeUsers
	run   func(ctx context.Context, q string, vars map[string]any) (map[string]any, []gqlErr)
}

type gqlErr struct{ Message, Code string }

func setup(t *testing.T) harness {
	h := harness{app: newFakeApp(), orch: newFakeOrch(), email: &fakeEmail{accounts: map[string]*emailv1.Account{}, owner: map[string]string{}}, users: &fakeUsers{}}
	root := &graph.Root{Users: h.users, Orch: h.orch, App: h.app, Email: h.email, MaxPageSize: 100}
	schema, err := graph.NewSchema(root, 8)
	if err != nil {
		t.Fatal(err)
	}
	h.run = func(ctx context.Context, q string, vars map[string]any) (map[string]any, []gqlErr) {
		r := schema.Exec(ctx, q, "", vars)
		var errs []gqlErr
		for _, e := range r.Errors {
			ge := gqlErr{Message: e.Message}
			if c, ok := e.Extensions["code"].(string); ok {
				ge.Code = c
			}
			errs = append(errs, ge)
		}
		var out map[string]any
		if r.Data != nil {
			json.Unmarshal(r.Data, &out)
		}
		return out, errs
	}
	return h
}

func (h harness) addAccount(user, email string) string {
	id := uuid.NewString()
	h.email.accounts[id] = &emailv1.Account{Id: id, Provider: "gmail", Email: email, Status: "active", Scopes: []string{"gmail.readonly"}, ReadOnly: true, CreatedAt: timestamppb.Now()}
	h.email.owner[id] = user
	return id
}

func as(u uuid.UUID) context.Context { return auth.WithUser(context.Background(), u) }

func TestUnauthenticatedRequestsAreRejected(t *testing.T) {
	h := setup(t)
	for _, q := range []string{`{ me { id } }`, `{ orchestrators { id } }`, `{ applications { total } }`, `{ integrations { id } }`,
		`mutation { activateOrchestrator(templateId:"job-application") { id } }`, `mutation { deleteMyData }`} {
		_, errs := h.run(context.Background(), q, nil)
		if len(errs) == 0 || errs[0].Code != "UNAUTHENTICATED" {
			t.Errorf("%s: want UNAUTHENTICATED, got %v", q, errs)
		}
	}
}

func TestMeAndTemplates(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	d, errs := h.run(as(u), `{ me { id email displayName } orchestratorTemplates { id availability name requiredIntegrations } }`, nil)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	if d["me"].(map[string]any)["displayName"] != "Ada" {
		t.Fatalf("%v", d)
	}
	ts := d["orchestratorTemplates"].([]any)
	if len(ts) != 2 || ts[0].(map[string]any)["availability"] != "AVAILABLE" || ts[1].(map[string]any)["availability"] != "COMING_SOON" {
		t.Fatalf("templates: %v", ts)
	}
}

func TestActivateOrchestratorIsIdempotentAndNewUserHasNone(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	d, _ := h.run(as(u), `{ orchestrators { id } }`, nil)
	if n := len(d["orchestrators"].([]any)); n != 0 {
		t.Fatalf("a new user has no orchestrators, got %d", n)
	}
	q := `mutation { activateOrchestrator(templateId:"job-application") { id templateId status onboardingComplete historyWindow account { id } } }`
	var ids []string
	for i := 0; i < 3; i++ {
		d, errs := h.run(as(u), q, nil)
		if len(errs) > 0 {
			t.Fatal(errs)
		}
		o := d["activateOrchestrator"].(map[string]any)
		ids = append(ids, o["id"].(string))
		if o["status"] != "AWAITING_INTEGRATION" || o["onboardingComplete"] != false || o["historyWindow"] != nil || o["account"] != nil {
			t.Fatalf("unexpected state: %v", o)
		}
	}
	if ids[0] != ids[1] || ids[1] != ids[2] {
		t.Fatalf("activation must be idempotent: %v", ids)
	}
	d, _ = h.run(as(u), `{ orchestrators { id } }`, nil)
	if n := len(d["orchestrators"].([]any)); n != 1 {
		t.Fatalf("one instance expected, got %d", n)
	}
}

func TestOnboardingMutationsMapEnumsAndAccount(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	acc := h.addAccount(u.String(), "me@gmail.com")
	d, _ := h.run(as(u), `mutation { activateOrchestrator(templateId:"job-application") { id } }`, nil)
	oid := d["activateOrchestrator"].(map[string]any)["id"].(string)

	cases := map[string]string{"LAST_24_HOURS": "24h", "LAST_7_DAYS": "7d", "LAST_30_DAYS": "30d", "FROM_NOW": "now"}
	for enum, want := range cases {
		d, errs := h.run(as(u), `mutation($o: ID!, $a: ID!, $w: HistoryWindow!) { configureHistoricalImport(orchestratorId:$o, accountId:$a, window:$w) { status historyWindow account { email readOnly status } } }`,
			map[string]any{"o": oid, "a": acc, "w": enum})
		if len(errs) > 0 {
			t.Fatal(enum, errs)
		}
		if h.orch.lastCfg.HistoryWindow != want || h.orch.lastCfg.UserId != u.String() {
			t.Fatalf("%s mapped to %q for %q", enum, h.orch.lastCfg.HistoryWindow, h.orch.lastCfg.UserId)
		}
		o := d["configureHistoricalImport"].(map[string]any)
		if o["historyWindow"] != enum || o["status"] != "READY" || o["account"].(map[string]any)["email"] != "me@gmail.com" {
			t.Fatalf("%v", o)
		}
	}
	if _, errs := h.run(as(u), `mutation($o: ID!, $a: ID!) { configureHistoricalImport(orchestratorId:$o, accountId:$a, window:LAST_24_HOURS) { id } }`,
		map[string]any{"o": "not-a-uuid", "a": acc}); len(errs) == 0 {
		t.Fatal("malformed ids must be rejected")
	}
	d, errs := h.run(as(u), `mutation($o: ID!) { startTracking(orchestratorId:$o) { kind status discovered applicationsCreated } }`, map[string]any{"o": oid})
	if len(errs) > 0 || d["startTracking"].(map[string]any)["kind"] != "backfill" || d["startTracking"].(map[string]any)["discovered"].(float64) != 3 {
		t.Fatalf("%v %v", d, errs)
	}
	h.run(as(u), `mutation($o: ID!) { pauseOrchestrator(id:$o) { id } }`, map[string]any{"o": oid})
	if h.orch.lastSet.Action != "pause" {
		t.Fatal(h.orch.lastSet)
	}
	h.run(as(u), `mutation($o: ID!) { resumeOrchestrator(id:$o) { id } }`, map[string]any{"o": oid})
	if h.orch.lastSet.Action != "resume" {
		t.Fatal(h.orch.lastSet)
	}
	d, _ = h.run(as(u), `query($o: ID!) { orchestrator(id:$o) { recentExecutions(limit: 3) { id status } latestExecution { id } } }`, map[string]any{"o": oid})
	if len(d["orchestrator"].(map[string]any)["recentExecutions"].([]any)) != 1 {
		t.Fatalf("%v", d)
	}
}

func TestCrossUserIsolation(t *testing.T) {
	h := setup(t)
	a, b := uuid.New(), uuid.New()
	appA := h.app.add(a.String(), "Acme")
	accA := h.addAccount(a.String(), "a@gmail.com")
	d, _ := h.run(as(a), `mutation { activateOrchestrator(templateId:"job-application") { id } }`, nil)
	orchA := d["activateOrchestrator"].(map[string]any)["id"].(string)

	// B cannot see or touch anything of A's, by id
	d, errs := h.run(as(b), `query($id: ID!) { application(id:$id) { summary { company } } }`, map[string]any{"id": appA})
	if len(errs) > 0 || d["application"] != nil {
		t.Fatalf("B read A's application: %v %v", d, errs)
	}
	d, errs = h.run(as(b), `query($id: ID!) { orchestrator(id:$id) { id } }`, map[string]any{"id": orchA})
	if len(errs) > 0 || d["orchestrator"] != nil {
		t.Fatalf("B read A's orchestrator: %v %v", d, errs)
	}
	for name, q := range map[string]string{
		"updateApplication":     `mutation($id: ID!) { updateApplication(id:$id, expectedVersion:3, input:{company:"X"}) { summary { id } } }`,
		"deleteApplication":     `mutation($id: ID!) { deleteApplication(id:$id) }`,
		"applicationEvents":     `query($id: ID!) { applicationEvents(applicationId:$id) { id } }`,
		"pauseOrchestrator":     `mutation($id: ID!) { pauseOrchestrator(id:$id) { id } }`,
		"startTracking":         `mutation($id: ID!) { startTracking(orchestratorId:$id) { id } }`,
		"disconnectIntegration": `mutation($id: ID!) { disconnectIntegration(accountId:$id) }`,
	} {
		id := appA
		switch name {
		case "pauseOrchestrator", "startTracking":
			id = orchA
		case "disconnectIntegration":
			id = accA
		}
		if _, errs := h.run(as(b), q, map[string]any{"id": id}); len(errs) == 0 {
			t.Errorf("%s: user B must not be able to act on user A's id", name)
		}
	}
	d, _ = h.run(as(b), `{ applications { rows { id } } integrations { id } orchestrators { id } tasks { id } }`, nil)
	for k, v := range d {
		if rows, ok := v.([]any); ok && len(rows) != 0 {
			t.Errorf("B sees %s of A: %v", k, rows)
		}
	}
	if pg := d["applications"].(map[string]any)["rows"].([]any); len(pg) != 0 {
		t.Fatalf("B sees A's applications: %v", pg)
	}
	// A still sees her own
	d, _ = h.run(as(a), `{ applications { rows { id company } } tasks { id } }`, nil)
	if len(d["applications"].(map[string]any)["rows"].([]any)) != 1 || len(d["tasks"].([]any)) != 1 {
		t.Fatalf("A lost her data: %v", d)
	}
	// the service saw the authenticated id, never a client supplied one
	if h.app.lastList.UserId != a.String() {
		t.Fatalf("user id forwarded: %q", h.app.lastList.UserId)
	}
}

func TestApplicationsPagingFiltersAndRows(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	h.app.add(u.String(), "Acme")
	orch := uuid.NewString()
	d, errs := h.run(as(u), `query($o: ID) { applications(orchestratorId:$o, filter:{statuses:[INTERVIEW, OFFER], hideClosed:true, search:"ac", actionRequired:true}, sort:{field:"company", desc:true}, page:2, pageSize:1000) {
		total page pageSize totalPages rows { id company status interviewRound interviewType version role nextActionAt sourceAccount orchestratorId } } }`, map[string]any{"o": orch})
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	p := d["applications"].(map[string]any)
	if p["pageSize"].(float64) != 100 || p["page"].(float64) != 2 || p["totalPages"].(float64) != 3 {
		t.Fatalf("page size must be capped server-side: %v", p)
	}
	row := p["rows"].([]any)[0].(map[string]any)
	if row["status"] != "INTERVIEW" || row["interviewRound"].(float64) != 2 || row["interviewType"] != "technical" || row["version"].(float64) != 3 || row["role"] != nil {
		t.Fatalf("row: %v", row)
	}
	l := h.app.lastList
	if l.Filter.OrchestratorInstanceId != orch || len(l.Filter.Statuses) != 2 || !l.Filter.HideClosed || l.Filter.ActionRequired == nil || !*l.Filter.ActionRequired || l.Sort.Field != "company" || !l.Sort.Desc {
		t.Fatalf("filter not forwarded: %+v", l)
	}
}

func TestApplicationDetailEventsTasksAndNotFound(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	id := h.app.add(u.String(), "Acme")
	d, errs := h.run(as(u), `query($id: ID!) { application(id:$id) { summary { company status } notes manualFields
		events(limit: 5) { id statusFrom statusTo interviewRound confidence actor statusApplied source { sourceType messageId subject } }
		tasks { id kind dueKind } contacts { name email role } } }`, map[string]any{"id": id})
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	a := d["application"].(map[string]any)
	ev := a["events"].([]any)[0].(map[string]any)
	if ev["statusTo"] != "INTERVIEW" || ev["statusApplied"] != true || ev["source"].(map[string]any)["messageId"] != "m1" || len(a["tasks"].([]any)) != 1 || len(a["contacts"].([]any)) != 1 {
		t.Fatalf("%v", a)
	}
	d, errs = h.run(as(u), `{ application(id:"`+uuid.NewString()+`") { notes } }`, nil)
	if len(errs) > 0 || d["application"] != nil {
		t.Fatalf("missing application must be null, got %v %v", d, errs)
	}
}

func TestUpdateApplicationMapsVersionConflict(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	id := h.app.add(u.String(), "Acme")
	q := `mutation($id: ID!, $v: Int!) { updateApplication(id:$id, expectedVersion:$v, input:{status: OFFER, interviewRound: 3, role:"SRE", clearNextActionAt:true, releaseManual:["status"], nextActionAt:"2030-01-02T03:04:05Z"}) { summary { id version } } }`
	d, errs := h.run(as(u), q, map[string]any{"id": id, "v": 3})
	if len(errs) > 0 {
		t.Fatalf("matching version must succeed: %v %v", d, errs)
	}
	r := h.app.lastUpd
	if r.ExpectedVersion != 3 || *r.Status != "OFFER" || *r.InterviewRound != 3 || *r.Role != "SRE" || !r.ClearNextActionAt || len(r.ReleaseManual) != 1 || r.NextActionAt == nil || r.UserId != u.String() {
		t.Fatalf("input not mapped: %+v", r)
	}
	_, errs = h.run(as(u), q, map[string]any{"id": id, "v": 2}) // stale
	if len(errs) != 1 || errs[0].Code != "VERSION_CONFLICT" || !strings.Contains(errs[0].Message, "version") {
		t.Fatalf("stale version must map to VERSION_CONFLICT: %v", errs)
	}
}

func TestSummaryByStatusIsCanonicalAndComplete(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	h.app.add(u.String(), "Acme")
	d, errs := h.run(as(u), `{ applicationSummary { total openReviews byStatus { status count } } }`, nil)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	s := d["applicationSummary"].(map[string]any)
	bs := s["byStatus"].([]any)
	if len(bs) != 9 || bs[0].(map[string]any)["status"] != "APPLIED" || bs[8].(map[string]any)["status"] != "ACCEPTED" {
		t.Fatalf("all nine statuses in canonical order expected: %v", bs)
	}
	got := map[string]float64{}
	for _, x := range bs {
		m := x.(map[string]any)
		got[m["status"].(string)] = m["count"].(float64)
	}
	if got["REJECTED"] != 4 || got["INTERVIEW"] != 1 || s["openReviews"].(float64) != 2 {
		t.Fatalf("rejected applications must stay visible in the counts: %v", got)
	}
}

func TestReviewResolution(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	d, errs := h.run(as(u), `{ reviewItems { id kind reason proposedCompany proposedStatus candidates { company status } } }`, nil)
	if len(errs) > 0 || len(d["reviewItems"].([]any)) != 1 {
		t.Fatal(d, errs)
	}
	rid, app := uuid.NewString(), uuid.NewString()
	if _, errs := h.run(as(u), `mutation($r: ID!) { resolveReview(id:$r, action: LINK) }`, map[string]any{"r": rid}); len(errs) == 0 {
		t.Fatal("LINK without an application id must be rejected")
	}
	if _, errs := h.run(as(u), `mutation($r: ID!, $a: ID) { resolveReview(id:$r, action: LINK, applicationId:$a) }`, map[string]any{"r": rid, "a": app}); len(errs) > 0 {
		t.Fatal(errs)
	}
	if h.app.lastRes.Action != "link" || h.app.lastRes.ApplicationId != app || h.app.lastRes.UserId != u.String() {
		t.Fatalf("%+v", h.app.lastRes)
	}
	h.run(as(u), `mutation($r: ID!) { resolveReview(id:$r, action: DISMISS) }`, map[string]any{"r": rid})
	if h.app.lastRes.Action != "dismiss" {
		t.Fatal(h.app.lastRes)
	}
}

func TestInfrastructureErrorsAreGeneric(t *testing.T) {
	h := setup(t)
	h.app.unavail = true
	_, errs := h.run(as(uuid.New()), `{ applications { total } }`, nil)
	if len(errs) != 1 || strings.Contains(errs[0].Message, "10.0.0.5") || errs[0].Message != "service temporarily unavailable" {
		t.Fatalf("internal addresses must not leak: %v", errs)
	}
}

func TestDepthLimitAndDeleteMyData(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	deep := `{ orchestrators { account { id } } }`
	for i := 0; i < 10; i++ {
		deep = `{ a ` + deep + ` }`
	}
	if _, errs := h.run(as(u), deep, nil); len(errs) == 0 {
		t.Fatal("overly deep queries must be rejected")
	}
	d, errs := h.run(as(u), `mutation { deleteMyData }`, nil)
	if len(errs) > 0 || d["deleteMyData"] != true || h.users.erased != u {
		t.Fatalf("%v %v erased=%v", d, errs, h.users.erased)
	}
}

func TestIntegrationsStatusFields(t *testing.T) {
	h := setup(t)
	u := uuid.New()
	id := h.addAccount(u.String(), "me@gmail.com")
	h.email.accounts[id].Status = "expired"
	d, errs := h.run(as(u), `{ integrations { id provider email status readOnly needsReauth scopes lastSyncedAt } }`, nil)
	if len(errs) > 0 {
		t.Fatal(errs)
	}
	i := d["integrations"].([]any)[0].(map[string]any)
	if i["needsReauth"] != true || i["readOnly"] != true || i["provider"] != "gmail" {
		t.Fatalf("%v", i)
	}
	if _, errs := h.run(as(u), `mutation($a: ID!) { disconnectIntegration(accountId:$a, deleteData:true) }`, map[string]any{"a": id}); len(errs) > 0 {
		t.Fatal(errs)
	}
	if !h.email.lastDisc.DeleteData || h.email.lastDisc.UserId != u.String() {
		t.Fatalf("%+v", h.email.lastDisc)
	}
}
