package application

import "strings"

// Application statuses. There is deliberately no required order between them: an application may skip stages,
// and nothing in this service ever sets REJECTED (or any status) from inactivity - every status change is an
// explicit call (agent tool with an email as evidence, or a user correction).
const (
	StApplied        = "APPLIED"
	StAssessment     = "ASSESSMENT"
	StScreening      = "SCREENING"
	StInterview      = "INTERVIEW"
	StFinalInterview = "FINAL_INTERVIEW"
	StOffer          = "OFFER"
	StRejected       = "REJECTED"
	StWithdrawn      = "WITHDRAWN"
	StAccepted       = "ACCEPTED"
)

var statuses = map[string]bool{
	StApplied: true, StAssessment: true, StScreening: true, StInterview: true, StFinalInterview: true,
	StOffer: true, StRejected: true, StWithdrawn: true, StAccepted: true,
}

// ValidStatus reports whether s is one of the supported (upper case) statuses.
func ValidStatus(s string) bool { return statuses[s] }

// IsClosed: the application is finished (hidden by "hide closed", never "action required").
func IsClosed(s string) bool { return s == StRejected || s == StWithdrawn || s == StAccepted }

// IsInterview reports the interview family of statuses (interview_round / interview_type apply to them).
func IsInterview(s string) bool { return s == StInterview || s == StFinalInterview }

// statusRankExpr orders the table by pipeline position when the user sorts by status (display only).
const statusRankExpr = `CASE a.status WHEN 'APPLIED' THEN 1 WHEN 'SCREENING' THEN 2 WHEN 'ASSESSMENT' THEN 3 WHEN 'INTERVIEW' THEN 4
 WHEN 'FINAL_INTERVIEW' THEN 5 WHEN 'OFFER' THEN 6 WHEN 'ACCEPTED' THEN 7 WHEN 'REJECTED' THEN 8 WHEN 'WITHDRAWN' THEN 9 ELSE 10 END`

func normStatus(s string) string { return strings.ToUpper(strings.TrimSpace(s)) }
