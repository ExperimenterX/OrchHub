package graph

import (
	"context"
	"errors"

	graphql "github.com/graph-gophers/graphql-go"

	applicationv1 "orchhub/internal/gen/applicationv1"
	emailv1 "orchhub/internal/gen/emailv1"
	orchestrationv1 "orchhub/internal/gen/orchestrationv1"
	"orchhub/internal/services/gateway/auth"
)

func (r *Root) instanceMutation(ctx context.Context, f func(user string) (*orchestrationv1.Instance, error)) (*orchestratorR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	i, err := f(u)
	if err != nil {
		return nil, gerr(err)
	}
	return &orchestratorR{i, r}, nil
}

// ActivateOrchestrator is an idempotent get-or-create of the user's instance of a template (template ids are
// slugs such as "job-application", not uuids). It never starts a sync.
func (r *Root) ActivateOrchestrator(ctx context.Context, a struct{ TemplateId graphql.ID }) (*orchestratorR, error) {
	if string(a.TemplateId) == "" {
		return nil, errors.New("invalid template id")
	}
	return r.instanceMutation(ctx, func(u string) (*orchestrationv1.Instance, error) {
		return r.Orch.ActivateOrchestrator(ctx, &orchestrationv1.ActivateOrchestratorRequest{UserId: u, TemplateId: string(a.TemplateId)})
	})
}

func (r *Root) ConfigureHistoricalImport(ctx context.Context, a struct {
	OrchestratorId graphql.ID
	AccountId      graphql.ID
	Window         string
}) (*orchestratorR, error) {
	oid, err := parseID(a.OrchestratorId)
	if err != nil {
		return nil, err
	}
	acc, err := parseID(a.AccountId)
	if err != nil {
		return nil, err
	}
	w, ok := enumToWindow[a.Window]
	if !ok {
		return nil, errors.New("invalid history window")
	}
	return r.instanceMutation(ctx, func(u string) (*orchestrationv1.Instance, error) {
		return r.Orch.ConfigureHistoricalImport(ctx, &orchestrationv1.ConfigureHistoricalImportRequest{UserId: u, InstanceId: oid, AccountId: acc, HistoryWindow: w})
	})
}

func (r *Root) StartTracking(ctx context.Context, a struct{ OrchestratorId graphql.ID }) (*executionR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	oid, err := parseID(a.OrchestratorId)
	if err != nil {
		return nil, err
	}
	e, err := r.Orch.StartTracking(ctx, &orchestrationv1.StartTrackingRequest{UserId: u, InstanceId: oid})
	if err != nil {
		return nil, gerr(err)
	}
	return &executionR{e}, nil
}

func (r *Root) setStatus(ctx context.Context, id graphql.ID, action string) (*orchestratorR, error) {
	oid, err := parseID(id)
	if err != nil {
		return nil, err
	}
	return r.instanceMutation(ctx, func(u string) (*orchestrationv1.Instance, error) {
		return r.Orch.SetInstanceStatus(ctx, &orchestrationv1.SetInstanceStatusRequest{UserId: u, InstanceId: oid, Action: action})
	})
}

func (r *Root) PauseOrchestrator(ctx context.Context, a struct{ ID graphql.ID }) (*orchestratorR, error) {
	return r.setStatus(ctx, a.ID, "pause")
}
func (r *Root) ResumeOrchestrator(ctx context.Context, a struct{ ID graphql.ID }) (*orchestratorR, error) {
	return r.setStatus(ctx, a.ID, "resume")
}
func (r *Root) DisableOrchestrator(ctx context.Context, a struct{ ID graphql.ID }) (*orchestratorR, error) {
	return r.setStatus(ctx, a.ID, "disable")
}

func (r *Root) UpdateSchedule(ctx context.Context, a struct {
	ID              graphql.ID
	IntervalMinutes int32
}) (*orchestratorR, error) {
	oid, err := parseID(a.ID)
	if err != nil {
		return nil, err
	}
	if a.IntervalMinutes < 1 {
		return nil, errors.New("interval must be at least 1 minute")
	}
	return r.instanceMutation(ctx, func(u string) (*orchestrationv1.Instance, error) {
		return r.Orch.UpdateSchedule(ctx, &orchestrationv1.UpdateScheduleRequest{UserId: u, InstanceId: oid, IntervalMinutes: a.IntervalMinutes})
	})
}

func (r *Root) TriggerSync(ctx context.Context, a struct{ OrchestratorId graphql.ID }) (*executionR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	oid, err := parseID(a.OrchestratorId)
	if err != nil {
		return nil, err
	}
	e, err := r.Orch.TriggerSync(ctx, &orchestrationv1.TriggerSyncRequest{UserId: u, InstanceId: oid})
	if err != nil {
		return nil, gerr(err)
	}
	return &executionR{e}, nil
}

func (r *Root) DisconnectIntegration(ctx context.Context, a struct {
	AccountId  graphql.ID
	DeleteData bool
}) (bool, error) {
	u, err := uid(ctx)
	if err != nil {
		return false, err
	}
	id, err := parseID(a.AccountId)
	if err != nil {
		return false, err
	}
	_, err = r.Email.DisconnectAccount(ctx, &emailv1.DisconnectAccountRequest{UserId: u, AccountId: id, DeleteData: a.DeleteData})
	return err == nil, gerr(err)
}

type updateIn struct {
	Company              *string
	Role                 *string
	Status               *string
	InterviewRound       *int32
	InterviewType        *string
	JobUrl               *string
	ExternalJobId        *string
	Notes                *string
	NextAction           *string
	RecruiterName        *string
	RecruiterEmail       *string
	ApplicationDate      *graphql.Time
	NextActionAt         *graphql.Time
	ClearNextActionAt    *bool
	ClearApplicationDate *bool
	ReleaseManual        *[]string
}

func (r *Root) UpdateApplication(ctx context.Context, a struct {
	ID              graphql.ID
	ExpectedVersion int32
	Input           updateIn
}) (*detailR, error) {
	u, err := uid(ctx)
	if err != nil {
		return nil, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return nil, err
	}
	in := a.Input
	req := &applicationv1.UpdateApplicationRequest{
		UserId: u, ApplicationId: id, ExpectedVersion: int64(a.ExpectedVersion),
		Company: in.Company, Role: in.Role, Status: in.Status, InterviewRound: in.InterviewRound, InterviewType: in.InterviewType,
		JobUrl: in.JobUrl, ExternalJobId: in.ExternalJobId, Notes: in.Notes, NextAction: in.NextAction,
		RecruiterName: in.RecruiterName, RecruiterEmail: in.RecruiterEmail,
		ApplicationDate: tp(in.ApplicationDate), NextActionAt: tp(in.NextActionAt),
		ClearNextActionAt:    in.ClearNextActionAt != nil && *in.ClearNextActionAt,
		ClearApplicationDate: in.ClearApplicationDate != nil && *in.ClearApplicationDate,
	}
	if in.ReleaseManual != nil {
		req.ReleaseManual = *in.ReleaseManual
	}
	d, err := r.App.UpdateApplication(ctx, req)
	if err != nil {
		return nil, gerr(err)
	}
	return r.detail(d), nil
}

func (r *Root) DeleteApplication(ctx context.Context, a struct{ ID graphql.ID }) (bool, error) {
	u, err := uid(ctx)
	if err != nil {
		return false, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return false, err
	}
	_, err = r.App.DeleteApplication(ctx, &applicationv1.DeleteApplicationRequest{UserId: u, ApplicationId: id})
	return err == nil, gerr(err)
}

type taskUpdateIn struct {
	Title    *string
	DueAt    *graphql.Time
	ClearDue *bool
	Status   *string
}

func (r *Root) UpdateTask(ctx context.Context, a struct {
	ID    graphql.ID
	Input taskUpdateIn
}) (bool, error) {
	u, err := uid(ctx)
	if err != nil {
		return false, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return false, err
	}
	_, err = r.App.UpdateTask(ctx, &applicationv1.UpdateTaskRequest{UserId: u, TaskId: id, Title: a.Input.Title,
		DueAt: tp(a.Input.DueAt), ClearDue: a.Input.ClearDue != nil && *a.Input.ClearDue, Status: a.Input.Status})
	return err == nil, gerr(err)
}

func (r *Root) ResolveReview(ctx context.Context, a struct {
	ID            graphql.ID
	Action        string
	ApplicationId *graphql.ID
}) (bool, error) {
	u, err := uid(ctx)
	if err != nil {
		return false, err
	}
	id, err := parseID(a.ID)
	if err != nil {
		return false, err
	}
	var action string
	switch a.Action {
	case "LINK":
		action = "link"
	case "CREATE":
		action = "create"
	case "DISMISS":
		action = "dismiss"
	default:
		return false, errBadAction
	}
	appID, err := parseOptID(a.ApplicationId)
	if err != nil {
		return false, err
	}
	if action == "link" && appID == "" {
		return false, errors.New("applicationId is required to link")
	}
	_, err = r.App.ResolveReview(ctx, &applicationv1.ResolveReviewRequest{UserId: u, ReviewId: id, Action: action, ApplicationId: appID})
	return err == nil, gerr(err)
}

// DeleteMyData erases the identity data here and asks every other service (via the outbox) to erase theirs.
func (r *Root) DeleteMyData(ctx context.Context) (bool, error) {
	id, ok := auth.UserID(ctx)
	if !ok {
		return false, errUnauth
	}
	if err := r.Users.EraseUser(ctx, id); err != nil {
		return false, errors.New("could not delete data")
	}
	return true, nil
}
