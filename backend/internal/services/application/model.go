package application

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "orchhub/internal/gen/applicationv1"
)

// App is one job_applications row (plus computed columns).
type App struct {
	ID                     uuid.UUID
	UserID                 uuid.UUID
	OrchestratorInstanceID uuid.UUID
	Company                string
	CompanyNorm            string
	Role                   *string
	RoleNorm               *string
	JobURL                 *string
	ExternalJobID          *string
	Status                 string
	StatusEventAt          *time.Time
	InterviewRound         *int32
	InterviewType          *string
	ApplicationDate        *time.Time
	LastActivityAt         *time.Time
	NextActionAt           *time.Time
	NextAction             *string
	Notes                  *string
	SourceAccountID        *uuid.UUID
	SourceAccountEmail     *string
	ManualFields           []string
	Version                int64
	CreatedAt              time.Time
	UpdatedAt              time.Time
	// computed by list/get queries
	ActionRequired bool
	RecruiterName  *string
	RecruiterEmail *string
}

const appCols = `a.id, a.user_id, a.orchestrator_instance_id, a.company, a.company_norm, a.role, a.role_norm, a.job_url, a.external_job_id,
 a.status, a.status_event_at, a.interview_round, a.interview_type, a.application_date, a.last_activity_at, a.next_action_at, a.next_action,
 a.notes, a.source_account_id, a.source_account_email, a.manual_fields, a.version, a.created_at, a.updated_at`

// actionExpr: an open application with something for the user to do.
const actionExpr = `(a.status NOT IN ('REJECTED','WITHDRAWN','ACCEPTED') AND
  (a.next_action IS NOT NULL OR EXISTS (SELECT 1 FROM application_tasks t WHERE t.user_id=a.user_id AND t.application_id=a.id AND t.status='open' AND t.due_kind<>'suggested')))`

const recruiterNameExpr = `(SELECT c.name FROM application_contacts c WHERE c.user_id=a.user_id AND c.application_id=a.id ORDER BY c.created_at, c.id LIMIT 1)`
const recruiterEmailExpr = `(SELECT c.email FROM application_contacts c WHERE c.user_id=a.user_id AND c.application_id=a.id ORDER BY c.created_at, c.id LIMIT 1)`

// appSelect selects appCols + the computed columns, matching scanApp.
const appSelect = appCols + `, ` + actionExpr + ` AS action_required, ` + recruiterNameExpr + `, ` + recruiterEmailExpr

type rowScanner interface{ Scan(dest ...any) error }

func scanApp(r rowScanner) (*App, error) {
	var a App
	err := r.Scan(&a.ID, &a.UserID, &a.OrchestratorInstanceID, &a.Company, &a.CompanyNorm, &a.Role, &a.RoleNorm, &a.JobURL, &a.ExternalJobID,
		&a.Status, &a.StatusEventAt, &a.InterviewRound, &a.InterviewType, &a.ApplicationDate, &a.LastActivityAt, &a.NextActionAt, &a.NextAction,
		&a.Notes, &a.SourceAccountID, &a.SourceAccountEmail, &a.ManualFields, &a.Version, &a.CreatedAt, &a.UpdatedAt,
		&a.ActionRequired, &a.RecruiterName, &a.RecruiterEmail)
	return &a, err
}

func (a *App) manual(f string) bool {
	for _, m := range a.ManualFields {
		if m == f {
			return true
		}
	}
	return false
}

func sv(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func ts(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func (a *App) proto() *pb.Application {
	var round int32
	if a.InterviewRound != nil {
		round = *a.InterviewRound
	}
	out := &pb.Application{
		Id: a.ID.String(), OrchestratorInstanceId: a.OrchestratorInstanceID.String(), Company: a.Company, Role: sv(a.Role),
		Status: a.Status, InterviewRound: round, InterviewType: sv(a.InterviewType), JobUrl: sv(a.JobURL), ExternalJobId: sv(a.ExternalJobID),
		ApplicationDate: ts(a.ApplicationDate), LastActivityAt: ts(a.LastActivityAt), NextActionAt: ts(a.NextActionAt), NextAction: sv(a.NextAction),
		SourceAccountEmail: sv(a.SourceAccountEmail), Version: a.Version, ActionRequired: a.ActionRequired,
		RecruiterName: sv(a.RecruiterName), RecruiterEmail: sv(a.RecruiterEmail),
		CreatedAt: timestamppb.New(a.CreatedAt), UpdatedAt: timestamppb.New(a.UpdatedAt),
	}
	if a.SourceAccountID != nil {
		out.SourceAccountId = a.SourceAccountID.String()
	}
	return out
}
