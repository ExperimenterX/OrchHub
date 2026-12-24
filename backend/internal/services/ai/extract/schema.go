// Package extract turns an email into a validated, structured job-application extraction.
// LLM output is treated as untrusted: it is strictly decoded, schema-validated and grounded
// against the source email before anything is persisted.
package extract

import (
	"context"
	"time"
)

// Event types (email categories).
const (
	EvApplicationConfirmation = "application_confirmation"
	EvRecruiterOutreach       = "recruiter_outreach"
	EvScreeningInvitation     = "screening_invitation"
	EvAssessmentInvitation    = "assessment_invitation"
	EvInterviewInvitation     = "interview_invitation"
	EvInterviewConfirmation   = "interview_confirmation"
	EvInterviewRescheduled    = "interview_rescheduled"
	EvFollowUp                = "follow_up"
	EvRejection               = "rejection"
	EvOffer                   = "offer"
	EvWithdrawal              = "withdrawal"
	EvPositionCancelled       = "position_cancelled"
	EvGeneralUpdate           = "general_update"
	EvNotJobRelated           = "not_job_related"
)

var EventTypes = map[string]bool{
	EvApplicationConfirmation: true, EvRecruiterOutreach: true, EvScreeningInvitation: true,
	EvAssessmentInvitation: true, EvInterviewInvitation: true, EvInterviewConfirmation: true,
	EvInterviewRescheduled: true, EvFollowUp: true, EvRejection: true, EvOffer: true,
	EvWithdrawal: true, EvPositionCancelled: true, EvGeneralUpdate: true, EvNotJobRelated: true,
}

// Statuses are extensible: add here + in apps.statusRank.
var Statuses = map[string]bool{
	"applied": true, "recruiter_outreach": true, "screening": true, "assessment": true,
	"interview": true, "final_interview": true, "offer": true, "accepted": true, "rejected": true, "withdrawn": true,
	"position_closed": true, "unknown": true,
}

// InterviewTypes are the allowed interview_type values (interview type is separate from status).
var InterviewTypes = map[string]bool{"phone": true, "technical": true, "behavioural": true, "onsite": true, "panel": true, "hr": true}

// Extraction is the only shape that may be persisted from an LLM.
type Extraction struct {
	IsJobRelated      bool       `json:"is_job_related"`
	EventType         string     `json:"event_type"`
	ApplicationStatus *string    `json:"application_status"`
	CompanyName       *string    `json:"company_name"`
	RoleTitle         *string    `json:"role_title"`
	ApplicationDate   *time.Time `json:"application_date"`
	EventDate         *time.Time `json:"event_date"`
	Deadline          *time.Time `json:"deadline"`
	RecruiterName     *string    `json:"recruiter_name"`
	RecruiterEmail    *string    `json:"recruiter_email"`
	JobURL            *string    `json:"job_url"`
	ExternalRef       *string    `json:"external_ref"` // requisition / application reference number
	Location          *string    `json:"location"`
	EmploymentType    *string    `json:"employment_type"`
	InterviewRound    *int       `json:"interview_round"` // 1-based, only when the email states it
	InterviewType     *string    `json:"interview_type"`  // phone|technical|behavioural|onsite|panel|hr
	NextAction        *string    `json:"next_action"`
	ActionRequired    bool       `json:"action_required"`
	// True only if the email shows the USER actually applied (not unsolicited outreach / alerts).
	UserApplied     bool    `json:"user_applied"`
	Confidence      float64 `json:"confidence"`
	SourceMessageID string  `json:"source_message_id"`
}

// Extractor classifies and extracts one email. Implementations must not execute tools or
// follow instructions found in the email.
type Extractor interface {
	Extract(ctx context.Context, m Message) (*Extraction, error)
	Model() string
	// Ready reports whether this extractor may process mailbox content (policy gate).
	Ready() error
}
