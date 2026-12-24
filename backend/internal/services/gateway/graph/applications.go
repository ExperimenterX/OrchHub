package graph

import (
	"context"
	"errors"

	graphql "github.com/graph-gophers/graphql-go"

	applicationv1 "orchhub/internal/gen/applicationv1"
)

// statusOrder is the canonical display order of ApplicationStatus (no ordering is enforced between stages).
var statusOrder = []string{"APPLIED", "ASSESSMENT", "SCREENING", "INTERVIEW", "FINAL_INTERVIEW", "OFFER", "REJECTED", "WITHDRAWN", "ACCEPTED"}

// ---------- filters ----------

type filterIn struct {
	Search               *string
	Company              *string
	Role                 *string
	Recruiter            *string
	Statuses             *[]string
	ExcludeStatuses      *[]string
	HideClosed           *bool
	AppliedFrom          *graphql.Time
	AppliedTo            *graphql.Time
	LastActivityFrom     *graphql.Time
	LastActivityTo       *graphql.Time
	NextActionFrom       *graphql.Time
	NextActionTo         *graphql.Time
	UpcomingDeadlineDays *int32
	AccountIds           *[]graphql.ID
	ActionRequired       *bool
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func (f *filterIn) toFilter(orchestratorID string) (*applicationv1.Filter, error) {
	out := &applicationv1.Filter{OrchestratorInstanceId: orchestratorID}
	if f == nil {
		return out, nil
	}
	out.Search, out.Company, out.Role, out.Recruiter = str(f.Search), str(f.Company), str(f.Role), str(f.Recruiter)
	if f.Statuses != nil {
		out.Statuses = *f.Statuses
	}
	if f.ExcludeStatuses != nil {
		out.ExcludeStatuses = *f.ExcludeStatuses
	}
	out.HideClosed = f.HideClosed != nil && *f.HideClosed
	out.AppliedFrom, out.AppliedTo = tp(f.AppliedFrom), tp(f.AppliedTo)
	out.LastActivityFrom, out.LastActivityTo = tp(f.LastActivityFrom), tp(f.LastActivityTo)
	out.NextActionFrom, out.NextActionTo = tp(f.NextActionFrom), tp(f.NextActionTo)
	if f.UpcomingDeadlineDays != nil {
		out.UpcomingDeadlineDays = *f.UpcomingDeadlineDays
	}
	if f.AccountIds != nil {
		for _, id := range *f.AccountIds {
			s, err := parseID(id)
			if err != nil {
				return nil, err
			}
			out.AccountIds = append(out.AccountIds, s)
		}
	}
	out.ActionRequired = f.ActionRequired
	return out, nil
}

// ---------- rows ----------

type rowR struct{ a *applicationv1.Application }

func (r rowR) ID() graphql.ID                 { return gid(r.a.Id) }
func (r rowR) OrchestratorId() graphql.ID     { return gid(r.a.OrchestratorInstanceId) }
func (r rowR) Company() string                { return r.a.Company }
func (r rowR) Role() *string                  { return nz(r.a.Role) }
func (r rowR) Status() string                 { return r.a.Status }
func (r rowR) InterviewRound() *int32         { return nzi(r.a.InterviewRound) }
func (r rowR) InterviewType() *string         { return nz(r.a.InterviewType) }
func (r rowR) JobUrl() *string                { return nz(r.a.JobUrl) }
func (r rowR) ExternalJobId() *string         { return nz(r.a.ExternalJobId) }
func (r rowR) ApplicationDate() *graphql.Time { return ts(r.a.ApplicationDate) }
func (r rowR) LastActivityAt() *graphql.Time  { return ts(r.a.LastActivityAt) }
func (r rowR) NextAction() *string            { return nz(r.a.NextAction) }
func (r rowR) NextActionAt() *graphql.Time    { return ts(r.a.NextActionAt) }
func (r rowR) RecruiterName() *string         { return nz(r.a.RecruiterName) }
func (r rowR) RecruiterEmail() *string        { return nz(r.a.RecruiterEmail) }
func (r rowR) SourceAccount() *string         { return nz(r.a.SourceAccountEmail) }
func (r rowR) ActionRequired() bool           { return r.a.ActionRequired }
func (r rowR) Version() int32                 { return int32(r.a.Version) }

type pageR struct {
	rows        []*applicationv1.Application
	total, page int32
	ps          int32
}

func (p pageR) Rows() []rowR {
	out := make([]rowR, len(p.rows))
	for i := range p.rows {
		out[i] = rowR{p.rows[i]}
	}
	return out
}
func (p pageR) Total() int32    { return p.total }
func (p pageR) Page() int32     { return p.page }
func (p pageR) PageSize() int32 { return p.ps }
func (p pageR) TotalPages() int32 {
	if p.ps == 0 {
		return 0
	}
	return (p.total + p.ps - 1) / p.ps
}

type sortIn struct {
	Field string
	Desc  *bool
}

func (r *Root) Applications(ctx context.Context, a struct {
	OrchestratorId *graphql.ID
	Filter         *filterIn
	Sort           *sortIn
	Page           int32
	PageSize       int32
}) (pageR, error) {
	u, err := uid(ctx)
	if err != nil {
		return pageR{}, err
	}
	oid, err := parseOptID(a.OrchestratorId)
	if err != nil {
		return pageR{}, err
	}
	f, err := a.Filter.toFilter(oid)
	if err != nil {
		return pageR{}, err
	}
	s := &applicationv1.Sort{Field: "last_activity", Desc: true}
	if a.Sort != nil {
		s = &applicationv1.Sort{Field: a.Sort.Field, Desc: a.Sort.Desc != nil && *a.Sort.Desc}
	}
	page, ps := a.Page, a.PageSize
	if page < 1 {
		page = 1
	}
	if ps < 1 {
		ps = 25
	}
	if r.MaxPageSize > 0 && int(ps) > r.MaxPageSize {
		ps = int32(r.MaxPageSize) // capped server-side
	}
	res, err := r.App.ListApplications(ctx, &applicationv1.ListApplicationsRequest{UserId: u, Filter: f, Sort: s, Page: page, PageSize: ps})
	if err != nil {
		return pageR{}, gerr(err)
	}
	p := pageR{rows: res.Rows, total: res.Total, page: res.Page, ps: res.PageSize}
	if p.page == 0 {
		p.page = page
	}
	if p.ps == 0 {
		p.ps = ps
	}
	return p, nil
}

// ---------- detail ----------

type detailR struct {
	d    *applicationv1.ApplicationDetail
	root *Root
}

func (d detailR) Summary() rowR          { return rowR{d.d.Summary} }
func (d detailR) Notes() *string         { return nz(d.d.Notes) }
func (d detailR) ManualFields() []string { return nonNil(d.d.ManualFields) }

type eventSourceR struct{ e *applicationv1.Evidence }

func (s eventSourceR) SourceType() string        { return s.e.SourceType }
func (s eventSourceR) MessageId() *string        { return nz(s.e.MessageId) }
func (s eventSourceR) ThreadId() *string         { return nz(s.e.ThreadId) }
func (s eventSourceR) Subject() *string          { return nz(s.e.Subject) }
func (s eventSourceR) ReceivedAt() *graphql.Time { return ts(s.e.ReceivedAt) }
func (s eventSourceR) Account() *string          { return nz(s.e.AccountId) }

func source(e *applicationv1.Evidence) *eventSourceR {
	if e == nil {
		return nil
	}
	return &eventSourceR{e}
}

type eventR struct {
	e *applicationv1.ApplicationEvent
}

func (e eventR) ID() graphql.ID              { return gid(e.e.Id) }
func (e eventR) EventType() string           { return e.e.EventType }
func (e eventR) StatusFrom() *string         { return nz(e.e.StatusFrom) }
func (e eventR) StatusTo() *string           { return nz(e.e.StatusTo) }
func (e eventR) InterviewType() *string      { return nz(e.e.InterviewType) }
func (e eventR) InterviewRound() *int32      { return nzi(e.e.InterviewRound) }
func (e eventR) OccurredAt() graphql.Time    { return tsv(e.e.OccurredAt) }
func (e eventR) Summary() string             { return e.e.Summary }
func (e eventR) ScheduledFor() *graphql.Time { return ts(e.e.ScheduledFor) }
func (e eventR) Deadline() *graphql.Time     { return ts(e.e.Deadline) }
func (e eventR) Source() *eventSourceR       { return source(e.e.Source) }
func (e eventR) Confidence() float64         { return e.e.Confidence }
func (e eventR) Actor() string               { return e.e.Actor }
func (e eventR) StatusApplied() bool         { return e.e.StatusApplied }

func (r *Root) events(ctx context.Context, appID string, limit, offset int32) ([]eventR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	if limit < 1 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	res, err := r.App.ListEvents(ctx, &applicationv1.ListEventsRequest{UserId: u, ApplicationId: appID, Limit: limit, Offset: offset})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]eventR, len(res.Events))
	for i := range res.Events {
		out[i] = eventR{res.Events[i]}
	}
	return out, nil
}

func (d detailR) Events(ctx context.Context, a struct{ Limit int32 }) ([]eventR, error) {
	return d.root.events(ctx, d.d.Summary.GetId(), a.Limit, 0)
}

func (r *Root) ApplicationEvents(ctx context.Context, a struct {
	ApplicationId graphql.ID
	Limit, Offset int32
}) ([]eventR, error) {
	id, err := parseID(a.ApplicationId)
	if err != nil {
		return nil, err
	}
	return r.events(ctx, id, a.Limit, a.Offset)
}

type taskR struct{ t *applicationv1.Task }

func (t taskR) ID() graphql.ID            { return gid(t.t.Id) }
func (t taskR) ApplicationId() graphql.ID { return gid(t.t.ApplicationId) }
func (t taskR) Company() string           { return t.t.Company }
func (t taskR) Role() *string             { return nz(t.t.Role) }
func (t taskR) Kind() string              { return t.t.Kind }
func (t taskR) Title() string             { return t.t.Title }
func (t taskR) DueAt() *graphql.Time      { return ts(t.t.DueAt) }
func (t taskR) DueKind() string           { return t.t.DueKind }
func (t taskR) Status() string            { return t.t.Status }

func wrapTasks(in []*applicationv1.Task) []taskR {
	out := make([]taskR, len(in))
	for i := range in {
		out[i] = taskR{in[i]}
	}
	return out
}

func (d detailR) Tasks() []taskR { return wrapTasks(d.d.Tasks) }

type contactR struct{ c *applicationv1.Contact }

func (c contactR) ID() graphql.ID { return gid(c.c.Id) }
func (c contactR) Name() string   { return c.c.Name }
func (c contactR) Email() string  { return c.c.Email }
func (c contactR) Role() *string  { return nz(c.c.Role) }

func (d detailR) Contacts() []contactR {
	out := make([]contactR, len(d.d.Contacts))
	for i := range d.d.Contacts {
		out[i] = contactR{d.d.Contacts[i]}
	}
	return out
}

func (r *Root) detail(d *applicationv1.ApplicationDetail) *detailR {
	if d.Summary == nil {
		d.Summary = &applicationv1.Application{}
	}
	return &detailR{d, r}
}

func (r *Root) Application(ctx context.Context, a struct{ ID graphql.ID }) (*detailR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return nil, err
	}
	d, err := r.App.GetApplication(ctx, &applicationv1.GetApplicationRequest{UserId: u, ApplicationId: id, EventLimit: 50})
	if notFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, gerr(err)
	}
	return r.detail(d), nil
}

func (r *Root) Tasks(ctx context.Context, a struct {
	ApplicationId  *graphql.ID
	OrchestratorId *graphql.ID
	Status         *string
	Limit          int32
}) ([]taskR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	appID, err := parseOptID(a.ApplicationId)
	if err != nil {
		return nil, err
	}
	oid, err := parseOptID(a.OrchestratorId)
	if err != nil {
		return nil, err
	}
	lim := a.Limit
	if lim < 1 || lim > 500 {
		lim = 100
	}
	res, err := r.App.ListTasks(ctx, &applicationv1.ListTasksRequest{UserId: u, ApplicationId: appID, OrchestratorInstanceId: oid, Status: str(a.Status), Limit: lim})
	if err != nil {
		return nil, gerr(err)
	}
	return wrapTasks(res.Tasks), nil
}

// ---------- summary ----------

type statusCountR struct {
	s string
	n int32
}

func (s statusCountR) Status() string { return s.s }
func (s statusCountR) Count() int32   { return s.n }

type summaryR struct{ s *applicationv1.Summary }

func (s summaryR) Total() int32               { return s.s.Total }
func (s summaryR) ActionRequired() int32      { return s.s.ActionRequired }
func (s summaryR) UpcomingAssessments() int32 { return s.s.UpcomingAssessments }
func (s summaryR) UpcomingInterviews() int32  { return s.s.UpcomingInterviews }
func (s summaryR) OpenReviews() int32         { return s.s.OpenReviews }
func (s summaryR) RecentlyUpdated() int32     { return s.s.RecentlyUpdated }
func (s summaryR) ByStatus() []statusCountR {
	out := make([]statusCountR, len(statusOrder))
	for i, st := range statusOrder {
		out[i] = statusCountR{st, s.s.ByStatus[st]}
	}
	return out
}

func (r *Root) ApplicationSummary(ctx context.Context, a struct{ OrchestratorId *graphql.ID }) (summaryR, error) {
	u, err := uid(ctx)
	if err != nil {
		return summaryR{}, err
	}
	oid, err := parseOptID(a.OrchestratorId)
	if err != nil {
		return summaryR{}, err
	}
	s, err := r.App.GetSummary(ctx, &applicationv1.GetSummaryRequest{UserId: u, OrchestratorInstanceId: oid})
	if err != nil {
		return summaryR{}, gerr(err)
	}
	return summaryR{s}, nil
}

// ---------- review ----------

type reviewR struct{ v *applicationv1.ReviewItem }

func (v reviewR) ID() graphql.ID           { return gid(v.v.Id) }
func (v reviewR) Kind() string             { return v.v.Kind }
func (v reviewR) Reason() string           { return v.v.Reason }
func (v reviewR) CreatedAt() graphql.Time  { return tsv(v.v.CreatedAt) }
func (v reviewR) Source() *eventSourceR    { return source(v.v.Source) }
func (v reviewR) ProposedCompany() *string { return nz(v.v.ProposedCompany) }
func (v reviewR) ProposedRole() *string    { return nz(v.v.ProposedRole) }
func (v reviewR) ProposedStatus() *string  { return nz(v.v.ProposedStatus) }
func (v reviewR) Candidates() []rowR {
	out := make([]rowR, len(v.v.Candidates))
	for i := range v.v.Candidates {
		out[i] = rowR{v.v.Candidates[i]}
	}
	return out
}

func (r *Root) ReviewItems(ctx context.Context, a struct{ OrchestratorId *graphql.ID }) ([]reviewR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	oid, err := parseOptID(a.OrchestratorId)
	if err != nil {
		return nil, err
	}
	res, err := r.App.ListReviewItems(ctx, &applicationv1.ListReviewItemsRequest{UserId: u, OrchestratorInstanceId: oid})
	if err != nil {
		return nil, gerr(err)
	}
	out := make([]reviewR, len(res.Items))
	for i := range res.Items {
		out[i] = reviewR{res.Items[i]}
	}
	return out, nil
}

var errBadAction = errors.New("invalid action")
