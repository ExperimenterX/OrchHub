// Package aitest holds test doubles for the AI Service: an in-memory Application Service implementing the generated
// gRPC client interface with the behaviours the agent relies on (user scoping, idempotency keys, stale-email rule,
// optimistic concurrency). It is only imported by tests.
package aitest

import (
	"context"
	"fmt"
	"google.golang.org/protobuf/proto"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	applicationv1 "orchhub/internal/gen/applicationv1"
)

// Rec is one stored application.
type Rec struct {
	App      *applicationv1.Application
	User     string
	Threads  map[string]bool
	StatusAt time.Time
	Events   []*applicationv1.ApplicationEvent
	Tasks    []*applicationv1.Task
}

// Review is a stored review item.
type Review struct {
	ID, User, Kind, Reason string
	Candidates             []string
	Proposed               string
}

// App is the fake ApplicationService client. Unimplemented RPCs panic on the nil embedded client.
type App struct {
	applicationv1.ApplicationServiceClient

	mu      sync.Mutex
	Apps    map[string]*Rec
	Reviews []*Review
	idem    map[string]*applicationv1.MutationResult
	// Calls records every mutating call as "<rpc>:<user>".
	Calls []string
	// Fail makes every RPC return this error (to simulate the service being down).
	Fail error
}

func NewApp() *App {
	return &App{Apps: map[string]*Rec{}, idem: map[string]*applicationv1.MutationResult{}}
}

func norm(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		if r >= 'A' && r <= 'Z' {
			return r + 32
		}
		return -1
	}, s)
}

// ---- inspection helpers (tests) ----

func (a *App) Count(user string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, r := range a.Apps {
		if r.User == user {
			n++
		}
	}
	return n
}

// Find returns the application of user with the given company/role (role "" matches any).
func (a *App) Find(user, company, role string) *Rec {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range a.Apps {
		if r.User == user && norm(r.App.Company) == norm(company) && (role == "" || norm(r.App.Role) == norm(role)) {
			return r
		}
	}
	return nil
}

func (a *App) MutationCalls() int { a.mu.Lock(); defer a.mu.Unlock(); return len(a.Calls) }

// ---- RPCs used by the agent ----

func (a *App) FindApplications(_ context.Context, in *applicationv1.FindApplicationsRequest, _ ...grpc.CallOption) (*applicationv1.FindApplicationsResponse, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	limit := int(in.Limit)
	if limit <= 0 || limit > 10 {
		limit = 5
	}
	var out []*applicationv1.Candidate
	for _, r := range a.Apps {
		if r.User != in.UserId {
			continue
		}
		var basis []string
		score := 0.0
		for _, t := range in.ThreadIds {
			if r.Threads[t] {
				basis, score = append(basis, "thread"), 1
			}
		}
		if in.ExternalJobId != "" && r.App.ExternalJobId == in.ExternalJobId {
			basis, score = append(basis, "external_job_id"), max(score, 0.95)
		}
		if in.Company != "" && norm(in.Company) == norm(r.App.Company) {
			if in.Role != "" && norm(in.Role) == norm(r.App.Role) {
				basis, score = append(basis, "company_role"), max(score, 0.85)
			} else {
				basis, score = append(basis, "company"), max(score, 0.4)
			}
		}
		if len(basis) > 0 {
			out = append(out, &applicationv1.Candidate{Application: clone(r.App), MatchBasis: basis, Score: score})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].Application.Id < out[j].Application.Id
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return &applicationv1.FindApplicationsResponse{Candidates: out}, nil
}

func clone(x *applicationv1.Application) *applicationv1.Application {
	return proto.Clone(x).(*applicationv1.Application)
}

func (a *App) replay(user, key string) (*applicationv1.MutationResult, bool) {
	if r, ok := a.idem[user+"|"+key]; ok {
		c := proto.Clone(r).(*applicationv1.MutationResult)
		c.Replayed = true
		return c, true
	}
	return nil, false
}

func (a *App) store(user, key, rpc string, r *applicationv1.MutationResult) *applicationv1.MutationResult {
	a.idem[user+"|"+key] = r
	a.Calls = append(a.Calls, rpc+":"+user)
	return r
}

func ts(t *timestamppb.Timestamp, def time.Time) time.Time {
	if t == nil {
		return def
	}
	return t.AsTime()
}

func (a *App) CreateApplication(_ context.Context, in *applicationv1.CreateApplicationRequest, _ ...grpc.CallOption) (*applicationv1.MutationResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	if in.Company == "" || in.Status == "" || in.IdempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "company, status and idempotency_key are required")
	}
	if r, ok := a.replay(in.UserId, in.IdempotencyKey); ok {
		return r, nil
	}
	if in.ExternalJobId != "" { // never duplicate a job
		for _, r := range a.Apps {
			if r.User == in.UserId && r.App.ExternalJobId == in.ExternalJobId {
				return a.store(in.UserId, in.IdempotencyKey, "CreateApplication", &applicationv1.MutationResult{Outcome: "noop", Application: clone(r.App)}), nil
			}
		}
	}
	at := ts(in.EventTime, time.Now())
	rec := &Rec{User: in.UserId, Threads: map[string]bool{}, StatusAt: at, App: &applicationv1.Application{
		Id: uuid.NewString(), OrchestratorInstanceId: in.OrchestratorInstanceId, Company: in.Company, Role: in.Role, Status: in.Status,
		InterviewRound: in.InterviewRound, InterviewType: in.InterviewType, JobUrl: in.JobUrl, ExternalJobId: in.ExternalJobId,
		ApplicationDate: in.ApplicationDate, LastActivityAt: timestamppb.New(at), SourceAccountId: in.SourceAccountId,
		SourceAccountEmail: in.SourceAccountEmail, Version: 1, RecruiterName: in.RecruiterName, RecruiterEmail: in.RecruiterEmail}}
	if t := in.GetEvidence().GetThreadId(); t != "" {
		rec.Threads[t] = true
	}
	rec.Events = append(rec.Events, &applicationv1.ApplicationEvent{Id: uuid.NewString(), EventType: "applied", StatusTo: in.Status, StatusApplied: true,
		InterviewRound: in.InterviewRound, InterviewType: in.InterviewType, OccurredAt: timestamppb.New(at), Source: in.Evidence, Confidence: in.Confidence, Actor: in.Actor})
	a.Apps[rec.App.Id] = rec
	return a.store(in.UserId, in.IdempotencyKey, "CreateApplication", &applicationv1.MutationResult{Outcome: "created", Application: clone(rec.App)}), nil
}

func (a *App) owned(user, id string) (*Rec, error) {
	r, ok := a.Apps[id]
	if !ok || r.User != user {
		return nil, status.Error(codes.NotFound, "application not found")
	}
	return r, nil
}

func (a *App) GetApplication(_ context.Context, in *applicationv1.GetApplicationRequest, _ ...grpc.CallOption) (*applicationv1.ApplicationDetail, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	r, err := a.owned(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	return &applicationv1.ApplicationDetail{Summary: clone(r.App), Events: r.Events, Tasks: r.Tasks}, nil
}

func (a *App) UpdateApplicationStatus(_ context.Context, in *applicationv1.UpdateApplicationStatusRequest, _ ...grpc.CallOption) (*applicationv1.MutationResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	if r, ok := a.replay(in.UserId, in.IdempotencyKey); ok {
		return r, nil
	}
	rec, err := a.owned(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	if in.ExpectedVersion != nil && *in.ExpectedVersion != rec.App.Version {
		return &applicationv1.MutationResult{Outcome: "conflict", Application: clone(rec.App)}, nil
	}
	for _, e := range rec.Events { // same email + same status already recorded (e.g. reprocessing): nothing to do
		if mid := in.GetEvidence().GetMessageId(); mid != "" && e.GetSource().GetMessageId() == mid && e.StatusTo == in.NewStatus {
			return a.store(in.UserId, in.IdempotencyKey, "UpdateApplicationStatus", &applicationv1.MutationResult{Outcome: "noop", Application: clone(rec.App)}), nil
		}
	}
	at := ts(in.EventTime, time.Now())
	ev := &applicationv1.ApplicationEvent{Id: uuid.NewString(), EventType: "status_changed", StatusFrom: rec.App.Status, StatusTo: in.NewStatus,
		InterviewRound: in.InterviewRound, InterviewType: in.InterviewType, OccurredAt: timestamppb.New(at), Summary: in.Summary,
		ScheduledFor: in.ScheduledFor, Deadline: in.Deadline, Source: in.Evidence, Confidence: in.Confidence, Actor: in.Actor}
	// stale-email rule: older than the email that set the current status, or a bare APPLIED after a later stage
	stale := at.Before(rec.StatusAt) || (in.NewStatus == "APPLIED" && rec.App.Status != "APPLIED")
	out := "applied"
	if stale {
		out = "recorded"
	} else {
		ev.StatusApplied = true
		rec.App.Status, rec.App.InterviewRound, rec.App.InterviewType, rec.StatusAt = in.NewStatus, in.InterviewRound, in.InterviewType, at
		rec.App.LastActivityAt = timestamppb.New(at)
	}
	if t := in.GetEvidence().GetThreadId(); t != "" {
		rec.Threads[t] = true
	}
	rec.Events = append(rec.Events, ev)
	rec.App.Version++
	return a.store(in.UserId, in.IdempotencyKey, "UpdateApplicationStatus", &applicationv1.MutationResult{Outcome: out, Application: clone(rec.App), EventId: ev.Id}), nil
}

func (a *App) RecordApplicationEvent(_ context.Context, in *applicationv1.RecordApplicationEventRequest, _ ...grpc.CallOption) (*applicationv1.MutationResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	if r, ok := a.replay(in.UserId, in.IdempotencyKey); ok {
		return r, nil
	}
	rec, err := a.owned(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	for _, e := range rec.Events {
		if mid := in.GetEvidence().GetMessageId(); mid != "" && e.GetSource().GetMessageId() == mid && e.EventType == in.EventType {
			return a.store(in.UserId, in.IdempotencyKey, "RecordApplicationEvent", &applicationv1.MutationResult{Outcome: "noop", Application: clone(rec.App)}), nil
		}
	}
	at := ts(in.EventTime, time.Now())
	ev := &applicationv1.ApplicationEvent{Id: uuid.NewString(), EventType: in.EventType, Summary: in.Summary, OccurredAt: timestamppb.New(at),
		ScheduledFor: in.ScheduledFor, Deadline: in.Deadline, InterviewType: in.InterviewType, InterviewRound: in.InterviewRound,
		Source: in.Evidence, Confidence: in.Confidence, Actor: in.Actor}
	if t := in.GetEvidence().GetThreadId(); t != "" {
		rec.Threads[t] = true
	}
	rec.Events = append(rec.Events, ev)
	rec.App.Version++
	return a.store(in.UserId, in.IdempotencyKey, "RecordApplicationEvent", &applicationv1.MutationResult{Outcome: "recorded", Application: clone(rec.App), EventId: ev.Id}), nil
}

func (a *App) CreateApplicationTask(_ context.Context, in *applicationv1.CreateApplicationTaskRequest, _ ...grpc.CallOption) (*applicationv1.MutationResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	if r, ok := a.replay(in.UserId, in.IdempotencyKey); ok {
		return r, nil
	}
	rec, err := a.owned(in.UserId, in.ApplicationId)
	if err != nil {
		return nil, err
	}
	for _, t := range rec.Tasks {
		if t.Kind == in.Kind && t.Title == in.Title {
			return a.store(in.UserId, in.IdempotencyKey, "CreateApplicationTask", &applicationv1.MutationResult{Outcome: "noop", TaskId: t.Id}), nil
		}
	}
	t := &applicationv1.Task{Id: uuid.NewString(), ApplicationId: in.ApplicationId, Company: rec.App.Company, Kind: in.Kind, Title: in.Title,
		DueAt: in.DueAt, DueKind: in.DueKind, Status: "open"}
	rec.Tasks = append(rec.Tasks, t)
	return a.store(in.UserId, in.IdempotencyKey, "CreateApplicationTask", &applicationv1.MutationResult{Outcome: "created", TaskId: t.Id}), nil
}

func (a *App) RequestManualReview(_ context.Context, in *applicationv1.RequestManualReviewRequest, _ ...grpc.CallOption) (*applicationv1.MutationResult, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.Fail != nil {
		return nil, a.Fail
	}
	if r, ok := a.replay(in.UserId, in.IdempotencyKey); ok {
		return r, nil
	}
	for _, id := range in.CandidateIds {
		if _, err := a.owned(in.UserId, id); err != nil { // another user's id can never be attached
			return nil, err
		}
	}
	rv := &Review{ID: uuid.NewString(), User: in.UserId, Kind: in.Kind, Reason: in.Reason, Candidates: in.CandidateIds,
		Proposed: fmt.Sprintf("%s/%s/%s", in.ProposedCompany, in.ProposedRole, in.ProposedStatus)}
	a.Reviews = append(a.Reviews, rv)
	return a.store(in.UserId, in.IdempotencyKey, "RequestManualReview", &applicationv1.MutationResult{Outcome: "review_created", ReviewItemId: rv.ID}), nil
}
