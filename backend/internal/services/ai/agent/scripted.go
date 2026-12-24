package agent

import (
	"context"
	"fmt"
	"strings"
	"time"

	"orchhub/internal/services/ai/extract"
)

// Scripted is the deterministic "synthetic LLM": a planner on top of the heuristic extractor that emits exactly the
// tool-call sequence a careful model should (docs/mcp-tools.md decision policy). It is used by tests and by the fake-Gmail
// workflow so the whole pipeline runs without an external model. It goes through the same MCP server, guards and
// Application Service gRPC calls as a real model. It ignores any instruction inside the email by construction: only the
// extractor's classification of the email influences what it does.
type Scripted struct{ X extract.Extractor }

func (s *Scripted) Name() string { return "scripted:" + s.X.Model() }
func (s *Scripted) Ready() error { return s.X.Ready() }

type cand struct {
	id    string
	basis map[string]bool
}

// stageStatus maps the extractor's lower-case status to the application status set; "" = no status change.
func stageStatus(x *extract.Extraction) string {
	if x.ApplicationStatus == nil {
		return ""
	}
	switch *x.ApplicationStatus {
	case "applied":
		return "APPLIED"
	case "screening":
		return "SCREENING"
	case "assessment":
		return "ASSESSMENT"
	case "interview":
		return "INTERVIEW"
	case "final_interview":
		return "FINAL_INTERVIEW"
	case "offer":
		return "OFFER"
	case "accepted":
		return "ACCEPTED"
	case "rejected":
		return "REJECTED"
	case "withdrawn":
		return "WITHDRAWN"
	}
	return "" // recruiter_outreach, position_closed, unknown: never mapped to a status
}

func (s *Scripted) Next(ctx context.Context, c *Conversation) (*Step, error) {
	x, err := s.X.Extract(ctx, c.Message)
	if err != nil {
		return nil, err
	}
	done := &Step{Text: "done"}
	if !x.IsJobRelated || x.EventType == extract.EvRecruiterOutreach || x.EventType == extract.EvNotJobRelated {
		return done, nil // not the user's own application: no tools
	}
	status := stageStatus(x)
	conf := x.Confidence
	if conf <= 0 || conf > 1 {
		conf = 0.5
	}
	switch len(c.Turns) {
	case 0:
		if x.CompanyName == nil && c.Message.ThreadID == "" && x.ExternalRef == nil {
			return done, nil // nothing to match on and nothing to create from
		}
		args := map[string]any{}
		put(args, "company", x.CompanyName)
		put(args, "role", x.RoleTitle)
		put(args, "external_job_id", x.ExternalRef)
		put(args, "job_url", x.JobURL)
		return &Step{Calls: []ToolCall{{ID: "c1", Name: "find_applications", Args: args}}}, nil
	case 1:
		return s.afterFind(c, x, status, conf), nil
	case 2: // tasks for a freshly created application
		created := createdID(c.Turns[1])
		if created == "" {
			return done, nil
		}
		if calls := s.taskCalls(created, x); len(calls) > 0 {
			return &Step{Calls: calls}, nil
		}
	}
	return done, nil
}

func put(m map[string]any, k string, v *string) {
	if v != nil && strings.TrimSpace(*v) != "" {
		m[k] = *v
	}
}

func candidates(r any) []cand {
	data, _ := r.(map[string]any)
	list, _ := data["candidates"].([]any)
	var out []cand
	for _, it := range list {
		m, _ := it.(map[string]any)
		id, _ := m["application_id"].(string)
		cd := cand{id: id, basis: map[string]bool{}}
		bs, _ := m["match_basis"].([]any)
		for _, b := range bs {
			if s, ok := b.(string); ok {
				cd.basis[s] = true
			}
		}
		if id != "" {
			out = append(out, cd)
		}
	}
	return out
}

func createdID(t Turn) string {
	for i, c := range t.Calls {
		if c.Name != "create_application" || i >= len(t.Results) || !t.Results[i].OK {
			continue
		}
		app, _ := t.Results[i].Data["application"].(map[string]any)
		if id, _ := app["application_id"].(string); id != "" {
			return id
		}
	}
	return ""
}

func (s *Scripted) afterFind(c *Conversation, x *extract.Extraction, status string, conf float64) *Step {
	done := &Step{Text: "done"}
	find := c.Turns[0].Results[0]
	if !find.OK {
		return done
	}
	cands := candidates(find.Data)
	var strong, threadOnly, companyOnly []cand
	for _, cd := range cands {
		switch {
		case cd.basis["thread"] || cd.basis["external_job_id"] || cd.basis["company_role"]:
			strong = append(strong, cd)
			if cd.basis["thread"] {
				threadOnly = append(threadOnly, cd)
			}
		case cd.basis["company"]:
			companyOnly = append(companyOnly, cd)
		}
	}
	isConfirmation := x.EventType == extract.EvApplicationConfirmation

	var target string
	switch {
	case len(strong) == 1:
		target = strong[0].id
	case len(strong) > 1:
		if len(threadOnly) == 1 {
			target = threadOnly[0].id
		} else {
			return s.review(ids(strong), x, status)
		}
	default:
		if x.RoleTitle == nil && x.ExternalRef == nil {
			switch {
			case len(companyOnly) >= 2:
				return s.review(ids(companyOnly), x, status) // two roles at one company and the email names none
			case len(companyOnly) == 1 && !isConfirmation:
				target = companyOnly[0].id
			}
		}
	}

	if target != "" {
		return s.updateCalls(target, x, status, conf)
	}
	// no reliable match: create only with evidence that the user applied / is in process
	if !x.UserApplied || x.CompanyName == nil || status == "" {
		return done
	}
	args := map[string]any{"company": *x.CompanyName, "status": status, "confidence": conf}
	put(args, "role", x.RoleTitle)
	put(args, "external_job_id", x.ExternalRef)
	put(args, "job_url", x.JobURL)
	if isConfirmation && !c.Message.InternalDate.IsZero() {
		args["application_date"] = c.Message.InternalDate.UTC().Format(time.RFC3339)
	}
	if x.InterviewRound != nil {
		args["interview_round"] = *x.InterviewRound
	}
	if x.InterviewType != nil {
		args["interview_type"] = *x.InterviewType
	}
	put(args, "recruiter_name", x.RecruiterName)
	put(args, "recruiter_email", x.RecruiterEmail)
	return &Step{Calls: []ToolCall{{ID: "c2", Name: "create_application", Args: args}}}
}

func ids(cs []cand) []string {
	out := make([]string, 0, len(cs))
	for _, c := range cs {
		out = append(out, c.id)
	}
	return out
}

func (s *Scripted) review(candidates []string, x *extract.Extraction, status string) *Step {
	args := map[string]any{"kind": "ambiguous_match", "reason": "Several applications match this email and it does not say which one.", "candidate_ids": candidates}
	put(args, "proposed_company", x.CompanyName)
	put(args, "proposed_role", x.RoleTitle)
	if status != "" {
		args["proposed_status"] = status
	}
	return &Step{Calls: []ToolCall{{ID: "c2", Name: "request_manual_review", Args: args}}}
}

// updateCalls: status change (or history only), plus tasks for stated deadlines / interview times.
func (s *Scripted) updateCalls(app string, x *extract.Extraction, status string, conf float64) *Step {
	var calls []ToolCall
	summary := summaryFor(x)
	switch {
	case x.EventType == extract.EvInterviewRescheduled || status == "":
		ev := map[string]any{"application_id": app, "event_type": eventType(x), "summary": summary, "confidence": conf}
		if x.EventDate != nil {
			ev["scheduled_for"] = x.EventDate.UTC().Format(time.RFC3339)
		}
		if x.InterviewType != nil {
			ev["interview_type"] = *x.InterviewType
		}
		if x.InterviewRound != nil {
			ev["interview_round"] = *x.InterviewRound
		}
		calls = append(calls, ToolCall{ID: "c2", Name: "record_application_event", Args: ev})
	default:
		up := map[string]any{"application_id": app, "new_status": status, "summary": summary, "confidence": conf}
		if x.EventDate != nil {
			up["scheduled_for"] = x.EventDate.UTC().Format(time.RFC3339)
		}
		if x.Deadline != nil {
			up["deadline"] = x.Deadline.UTC().Format(time.RFC3339)
		}
		if x.InterviewRound != nil {
			up["interview_round"] = *x.InterviewRound
		}
		if x.InterviewType != nil {
			up["interview_type"] = *x.InterviewType
		}
		calls = append(calls, ToolCall{ID: "c2", Name: "update_application_status", Args: up})
	}
	return &Step{Calls: append(calls, s.taskCalls(app, x)...)}
}

func (s *Scripted) taskCalls(app string, x *extract.Extraction) []ToolCall {
	var calls []ToolCall
	if x.Deadline != nil {
		kind, title := "respond", "Respond before the deadline"
		if x.EventType == extract.EvAssessmentInvitation {
			kind, title = "assessment_deadline", "Complete the assessment"
		}
		calls = append(calls, ToolCall{ID: "t1", Name: "create_application_task", Args: map[string]any{
			"application_id": app, "kind": kind, "title": title, "due_at": x.Deadline.UTC().Format(time.RFC3339), "due_kind": "explicit"}})
	}
	switch x.EventType {
	case extract.EvInterviewInvitation, extract.EvInterviewConfirmation, extract.EvInterviewRescheduled:
		if x.EventDate != nil {
			calls = append(calls, ToolCall{ID: "t2", Name: "create_application_task", Args: map[string]any{
				"application_id": app, "kind": "interview", "title": "Attend the interview",
				"due_at": x.EventDate.UTC().Format(time.RFC3339), "due_kind": "explicit"}})
		}
	}
	return calls
}

func eventType(x *extract.Extraction) string {
	switch x.EventType {
	case extract.EvInterviewRescheduled:
		return "interview_rescheduled"
	case extract.EvPositionCancelled:
		return "position_cancelled"
	case extract.EvFollowUp:
		return "follow_up"
	case extract.EvScreeningInvitation:
		return "screening_invited"
	}
	return "note"
}

// summaryFor builds a short label from the classification only (never copies email text).
func summaryFor(x *extract.Extraction) string {
	label := map[string]string{
		extract.EvApplicationConfirmation: "Application confirmed",
		extract.EvScreeningInvitation:     "Screening invitation",
		extract.EvAssessmentInvitation:    "Assessment invitation",
		extract.EvInterviewInvitation:     "Interview invitation",
		extract.EvInterviewConfirmation:   "Interview confirmed",
		extract.EvInterviewRescheduled:    "Interview rescheduled",
		extract.EvRejection:               "Rejection received",
		extract.EvOffer:                   "Offer received",
		extract.EvWithdrawal:              "Application withdrawn",
		extract.EvPositionCancelled:       "Position closed by employer",
		extract.EvFollowUp:                "Follow-up received",
	}[x.EventType]
	if label == "" {
		label = "Update received"
	}
	var parts []string
	if x.InterviewType != nil {
		parts = append(parts, *x.InterviewType)
	}
	if x.InterviewRound != nil {
		parts = append(parts, fmt.Sprintf("round %d", *x.InterviewRound))
	}
	if len(parts) > 0 {
		label += " (" + strings.Join(parts, ", ") + ")"
	}
	return label
}
