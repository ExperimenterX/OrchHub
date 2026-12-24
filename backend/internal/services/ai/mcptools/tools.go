package mcptools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	applicationv1 "orchhub/internal/gen/applicationv1"
	"orchhub/internal/services/ai/extract"
)

// Stable error codes returned to the model.
const (
	CodeInvalid     = "invalid_argument"
	CodeNotFound    = "not_found"
	CodeConflict    = "conflict"
	CodeBudget      = "budget_exceeded"
	CodeForbidden   = "forbidden"
	CodeUnavailable = "unavailable"
)

// Statuses are the application statuses the Application Service accepts. No ordering is implied.
var Statuses = map[string]bool{"APPLIED": true, "ASSESSMENT": true, "SCREENING": true, "INTERVIEW": true, "FINAL_INTERVIEW": true,
	"OFFER": true, "REJECTED": true, "WITHDRAWN": true, "ACCEPTED": true}

var taskKinds = map[string]bool{"assessment_deadline": true, "interview": true, "follow_up": true, "respond": true, "other": true}
var reviewKinds = map[string]bool{"ambiguous_match": true, "low_confidence": true, "conflicting_information": true}
var eventTypeRe = regexp.MustCompile(`^[a-z][a-z_]{2,39}$`)

type toolErr struct {
	Code      string
	Msg       string
	Transient bool // infrastructure failure: the pipeline should retry the whole run, the model must not paper over it
}

// ToolSpec describes one tool for a model.
type ToolSpec struct {
	Name        string
	Description string
	Schema      json.RawMessage // JSON Schema (additionalProperties:false)
}

const statusEnum = `["APPLIED","ASSESSMENT","SCREENING","INTERVIEW","FINAL_INTERVIEW","OFFER","REJECTED","WITHDRAWN","ACCEPTED"]`

// Specs is the complete, fixed tool list. There is deliberately no generic query/SQL tool and no tool that accepts a
// user, orchestrator, account or message identifier.
var Specs = []ToolSpec{
	{"find_applications", "Look up the user's existing applications that may match this email (indexed, at most 5). Provide only what the email states.",
		json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{
 "company":{"type":"string","maxLength":200},"role":{"type":"string","maxLength":200},
 "external_job_id":{"type":"string","maxLength":100},"job_url":{"type":"string","maxLength":2000},
 "limit":{"type":"integer","minimum":1,"maximum":5}}}`)},
	{"get_application", "Read one application returned by find_applications (summary, manual fields, recent events, open tasks, contacts).",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["application_id"],"properties":{"application_id":{"type":"string"}}}`)},
	{"create_application", "Create a new application. Only when the email shows the user applied / is in process for this company. Never for newsletters, job alerts or unsolicited recruiter outreach. Never invent unknown fields; omit them.",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["company","status","confidence"],"properties":{
 "company":{"type":"string","maxLength":200},"role":{"type":"string","maxLength":200},"status":{"enum":` + statusEnum + `},
 "interview_round":{"type":"integer","minimum":1,"maximum":20},"interview_type":{"type":"string","maxLength":40},
 "external_job_id":{"type":"string","maxLength":100},"job_url":{"type":"string","maxLength":2000},
 "application_date":{"type":"string","format":"date-time"},"recruiter_name":{"type":"string","maxLength":120},
 "recruiter_email":{"type":"string","maxLength":200},"confidence":{"type":"number","minimum":0,"maximum":1},
 "evidence_excerpt":{"type":"string","maxLength":200}}}`)},
	{"update_application_status", "Change an application's status because of this email. Stale emails are recorded in history without changing the status. Never infer rejection from silence.",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["application_id","new_status","confidence"],"properties":{
 "application_id":{"type":"string"},"new_status":{"enum":` + statusEnum + `},
 "interview_round":{"type":"integer","minimum":1,"maximum":20},"interview_type":{"type":"string","maxLength":40},
 "scheduled_for":{"type":"string","format":"date-time"},"deadline":{"type":"string","format":"date-time"},
 "summary":{"type":"string","maxLength":300},"confidence":{"type":"number","minimum":0,"maximum":1},
 "evidence_excerpt":{"type":"string","maxLength":200},"expected_version":{"type":"integer","minimum":1}}}`)},
	{"record_application_event", "Record history for an application without changing its status (interview rescheduled, follow-up, recruiter contact, note).",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["application_id","event_type","summary","confidence"],"properties":{
 "application_id":{"type":"string"},"event_type":{"type":"string","maxLength":40},"summary":{"type":"string","maxLength":300},
 "scheduled_for":{"type":"string","format":"date-time"},"deadline":{"type":"string","format":"date-time"},
 "interview_type":{"type":"string","maxLength":40},"interview_round":{"type":"integer","minimum":1,"maximum":20},
 "recruiter_name":{"type":"string","maxLength":120},"recruiter_email":{"type":"string","maxLength":200},
 "confidence":{"type":"number","minimum":0,"maximum":1},"evidence_excerpt":{"type":"string","maxLength":200}}}`)},
	{"create_application_task", "Create a follow-up task for an application. due_kind 'explicit' only when the email states the date.",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["application_id","kind","title"],"properties":{
 "application_id":{"type":"string"},"kind":{"enum":["assessment_deadline","interview","follow_up","respond","other"]},
 "title":{"type":"string","maxLength":200},"due_at":{"type":"string","format":"date-time"},"due_kind":{"enum":["explicit","suggested"]}}}`)},
	{"request_manual_review", "Ask the user to review this email when several applications are plausible, confidence is low, or it contradicts stored data. Prefer this over guessing.",
		json.RawMessage(`{"type":"object","additionalProperties":false,"required":["kind","reason"],"properties":{
 "kind":{"enum":["ambiguous_match","low_confidence","conflicting_information"]},"reason":{"type":"string","maxLength":300},
 "candidate_ids":{"type":"array","maxItems":10,"items":{"type":"string"}},
 "proposed_company":{"type":"string","maxLength":200},"proposed_role":{"type":"string","maxLength":200},"proposed_status":{"enum":` + statusEnum + `}}}`)},
}

// New builds the MCP server. app is the Application Service client; every call is user-scoped by the Run in ctx.
func New(app applicationv1.ApplicationServiceClient) *server.MCPServer {
	s := server.NewMCPServer("orchhub-applications", "1.0.0")
	t := &tools{app: app}
	h := map[string]handler{
		"find_applications": t.find, "get_application": t.get, "create_application": t.create,
		"update_application_status": t.updateStatus, "record_application_event": t.recordEvent,
		"create_application_task": t.createTask, "request_manual_review": t.requestReview,
	}
	for _, sp := range Specs {
		s.AddTool(mcp.Tool{Name: sp.Name, Description: sp.Description, RawInputSchema: sp.Schema}, wrap(sp.Name, h[sp.Name]))
	}
	return s
}

type handler func(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr)

func wrap(name string, h handler) server.ToolHandlerFunc {
	return func(ctx context.Context, req mcp.CallToolRequest) (res *mcp.CallToolResult, err error) {
		defer func() {
			if r := recover(); r != nil {
				res, err = errResult(&toolErr{Code: CodeUnavailable, Msg: "tool failed", Transient: true}), nil
			}
		}()
		run := runFrom(ctx)
		if run == nil { // a call that did not come through the AI Service's run binding has no authority
			return errResult(&toolErr{Code: CodeForbidden, Msg: "no authenticated run context"}), nil
		}
		if te := run.begin(name); te != nil {
			return errResult(te), nil
		}
		v, te := h(ctx, run, req)
		if te != nil {
			return errResult(te), nil
		}
		b, _ := json.Marshal(v)
		return mcp.NewToolResultText(string(b)), nil
	}
}

func errResult(te *toolErr) *mcp.CallToolResult {
	b, _ := json.Marshal(map[string]any{"ok": false, "code": te.Code, "message": te.Msg, "transient": te.Transient})
	return mcp.NewToolResultError(string(b))
}

type tools struct {
	app applicationv1.ApplicationServiceClient
}

// decode strictly: unknown arguments (including anything identifier-like such as user_id) and wrong types are rejected.
func decode(req mcp.CallToolRequest, dst any) *toolErr {
	b, err := json.Marshal(req.GetArguments())
	if err != nil {
		return &toolErr{Code: CodeInvalid, Msg: "arguments are not valid JSON"}
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return &toolErr{Code: CodeInvalid, Msg: "invalid arguments: " + err.Error()}
	}
	return nil
}

func grpcErr(err error) *toolErr {
	switch status.Code(err) {
	case codes.NotFound:
		return &toolErr{Code: CodeNotFound, Msg: "not found"}
	case codes.InvalidArgument:
		return &toolErr{Code: CodeInvalid, Msg: status.Convert(err).Message()}
	case codes.Aborted, codes.FailedPrecondition, codes.AlreadyExists:
		return &toolErr{Code: CodeConflict, Msg: status.Convert(err).Message()}
	case codes.PermissionDenied, codes.Unauthenticated:
		return &toolErr{Code: CodeForbidden, Msg: "forbidden"}
	}
	return &toolErr{Code: CodeUnavailable, Msg: "application service unavailable", Transient: true}
}

// ---- validation helpers ----

func cleanText(s string, max int) string {
	var b strings.Builder
	for _, r := range s {
		switch {
		case unicode.IsControl(r):
			b.WriteRune(' ')
		case r == '<' || r == '>':
		default:
			b.WriteRune(r)
		}
	}
	out := strings.Join(strings.Fields(b.String()), " ")
	if rs := []rune(out); len(rs) > max {
		out = string(rs[:max])
	}
	return out
}

func parseTime(field, s string) (*timestamppb.Timestamp, *toolErr) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, strings.TrimSpace(s))
	if err != nil {
		return nil, &toolErr{Code: CodeInvalid, Msg: field + " must be RFC3339"}
	}
	if t.Year() < 2000 || t.After(time.Now().AddDate(5, 0, 0)) {
		return nil, &toolErr{Code: CodeInvalid, Msg: field + " is not plausible"}
	}
	return timestamppb.New(t.UTC()), nil
}

func checkStatus(s string) *toolErr {
	if !Statuses[s] {
		return &toolErr{Code: CodeInvalid, Msg: fmt.Sprintf("status %q is not allowed", s)}
	}
	return nil
}

func checkConfidence(c *float64) *toolErr {
	if c == nil || *c != *c || *c < 0 || *c > 1 {
		return &toolErr{Code: CodeInvalid, Msg: "confidence must be a number between 0 and 1"}
	}
	return nil
}

func checkInterview(round *int, typ string) (int32, string, *toolErr) {
	var r int32
	if round != nil {
		if *round < 1 || *round > 20 {
			return 0, "", &toolErr{Code: CodeInvalid, Msg: "interview_round must be 1..20"}
		}
		r = int32(*round)
	}
	t := strings.ToLower(cleanText(typ, 40))
	if t != "" && !extract.InterviewTypes[t] {
		return 0, "", &toolErr{Code: CodeInvalid, Msg: "interview_type must be one of phone, technical, behavioural, onsite, panel, hr"}
	}
	return r, t, nil
}

// requireKnown enforces id provenance: the id must have been returned to this run.
func (r *Run) requireKnown(id string) *toolErr {
	if id == "" || !r.knows(id) {
		return &toolErr{Code: CodeInvalid, Msg: "application_id must come from find_applications, get_application or create_application in this run"}
	}
	return nil
}

func appBrief(a *applicationv1.Application) map[string]any {
	if a == nil {
		return nil
	}
	m := map[string]any{"application_id": a.Id, "company": a.Company, "role": a.Role, "status": a.Status, "version": a.Version}
	if a.InterviewRound > 0 {
		m["interview_round"] = a.InterviewRound
	}
	if a.LastActivityAt != nil {
		m["last_activity_at"] = a.LastActivityAt.AsTime().Format(time.RFC3339)
	}
	return m
}

// ---- tools ----

type findArgs struct {
	Company       string `json:"company"`
	Role          string `json:"role"`
	ExternalJobID string `json:"external_job_id"`
	JobURL        string `json:"job_url"`
	Limit         *int   `json:"limit"`
}

func (t *tools) find(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a findArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	limit := int32(5)
	if a.Limit != nil && *a.Limit >= 1 && *a.Limit <= 5 {
		limit = int32(*a.Limit)
	}
	in := &applicationv1.FindApplicationsRequest{UserId: run.UserID, OrchestratorInstanceId: run.InstanceID,
		Company: cleanText(a.Company, 200), Role: cleanText(a.Role, 200), ExternalJobId: cleanText(a.ExternalJobID, 100),
		JobUrl: cleanText(a.JobURL, 2000), Limit: limit}
	if run.ThreadID != "" {
		in.ThreadIds = []string{run.ThreadID} // the thread of THIS email, supplied by the server
	}
	resp, err := t.app.FindApplications(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	cands := make([]map[string]any, 0, len(resp.Candidates))
	for i, c := range resp.Candidates {
		if i >= 5 {
			break
		}
		run.know(c.GetApplication().GetId())
		m := appBrief(c.Application)
		m["match_basis"], m["score"] = c.MatchBasis, c.Score
		cands = append(cands, m)
	}
	return map[string]any{"ok": true, "candidates": cands}, nil
}

type getArgs struct {
	ApplicationID string `json:"application_id"`
}

func (t *tools) get(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a getArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	if te := run.requireKnown(a.ApplicationID); te != nil {
		return nil, te
	}
	d, err := t.app.GetApplication(ctx, &applicationv1.GetApplicationRequest{UserId: run.UserID, ApplicationId: a.ApplicationID, EventLimit: 10})
	if err != nil {
		return nil, grpcErr(err)
	}
	evs := []map[string]any{}
	for i, e := range d.Events {
		if i >= 10 {
			break
		}
		m := map[string]any{"event_type": e.EventType, "actor": e.Actor, "status_applied": e.StatusApplied}
		if e.StatusTo != "" {
			m["status_from"], m["status_to"] = e.StatusFrom, e.StatusTo
		}
		if e.OccurredAt != nil {
			m["occurred_at"] = e.OccurredAt.AsTime().Format(time.RFC3339)
		}
		evs = append(evs, m)
	}
	tasks := []map[string]any{}
	for _, k := range d.Tasks {
		if k.Status == "open" && len(tasks) < 10 {
			m := map[string]any{"kind": k.Kind, "title": k.Title, "due_kind": k.DueKind}
			if k.DueAt != nil {
				m["due_at"] = k.DueAt.AsTime().Format(time.RFC3339)
			}
			tasks = append(tasks, m)
		}
	}
	contacts := []map[string]any{}
	for i, c := range d.Contacts {
		if i < 5 {
			contacts = append(contacts, map[string]any{"name": c.Name})
		}
	}
	run.know(d.GetSummary().GetId())
	return map[string]any{"ok": true, "application": appBrief(d.Summary), "manual_fields": d.ManualFields, "events": evs, "open_tasks": tasks, "contacts": contacts}, nil
}

type createArgs struct {
	Company         string   `json:"company"`
	Role            string   `json:"role"`
	Status          string   `json:"status"`
	InterviewRound  *int     `json:"interview_round"`
	InterviewType   string   `json:"interview_type"`
	ExternalJobID   string   `json:"external_job_id"`
	JobURL          string   `json:"job_url"`
	ApplicationDate string   `json:"application_date"`
	RecruiterName   string   `json:"recruiter_name"`
	RecruiterEmail  string   `json:"recruiter_email"`
	Confidence      *float64 `json:"confidence"`
	EvidenceExcerpt string   `json:"evidence_excerpt"`
}

func (t *tools) create(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a createArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	company := cleanText(a.Company, 200)
	if company == "" || !run.grounded(company) { // anti-fabrication: the company must appear in the email
		return nil, &toolErr{Code: CodeInvalid, Msg: "company is required and must appear in the email"}
	}
	if te := checkStatus(a.Status); te != nil {
		return nil, te
	}
	if te := run.checkStatusSupport(a.Status); te != nil {
		return nil, te
	}
	if te := checkConfidence(a.Confidence); te != nil {
		return nil, te
	}
	round, itype, te := checkInterview(a.InterviewRound, a.InterviewType)
	if te != nil {
		return nil, te
	}
	appDate, te := parseTime("application_date", a.ApplicationDate)
	if te != nil {
		return nil, te
	}
	dropped := []string{}
	if appDate != nil && !run.dateStated(appDate.AsTime()) {
		appDate = nil // never invent a date: the service falls back to the email's own timestamp
		dropped = append(dropped, "application_date")
	}
	role := cleanText(a.Role, 200)
	if role != "" && !run.grounded(role) {
		role = ""
		dropped = append(dropped, "role")
	}
	jobID := cleanText(a.ExternalJobID, 100)
	if jobID != "" && !run.grounded(jobID) {
		jobID = ""
		dropped = append(dropped, "external_job_id")
	}
	jobURL := ""
	if a.JobURL != "" {
		if u, err := url.Parse(strings.TrimSpace(a.JobURL)); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" &&
			len(a.JobURL) <= 2000 && run.grounded(strings.TrimRight(a.JobURL, "/")) {
			jobURL = u.String()
		} else {
			dropped = append(dropped, "job_url")
		}
	}
	rname, remail := cleanText(a.RecruiterName, 120), strings.ToLower(cleanText(a.RecruiterEmail, 200))
	if rname != "" && !run.grounded(rname) {
		rname = ""
		dropped = append(dropped, "recruiter_name")
	}
	if remail != "" && !run.grounded(remail) {
		remail = ""
		dropped = append(dropped, "recruiter_email")
	}
	if te := run.reserveCreate(); te != nil {
		return nil, te
	}
	in := &applicationv1.CreateApplicationRequest{
		UserId: run.UserID, OrchestratorInstanceId: run.InstanceID, Company: company, Role: role, Status: a.Status,
		InterviewRound: round, InterviewType: itype, JobUrl: jobURL, ExternalJobId: jobID, ApplicationDate: appDate,
		EventTime: run.eventTime(), SourceAccountId: run.AccountID, SourceAccountEmail: run.AccountEmail,
		Evidence: run.evidence(a.EvidenceExcerpt), Confidence: *a.Confidence, RecruiterName: rname, RecruiterEmail: remail, Actor: "ai",
	}
	// One create per email: the key does not depend on model-chosen fields, so a retried run (even if the model words or
	// orders things differently) replays the first create instead of making a second application.
	in.IdempotencyKey = run.key("create_application", struct{}{})
	res, err := t.app.CreateApplication(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	if id := res.GetApplication().GetId(); id != "" {
		run.know(id)
		if res.Outcome == "created" {
			run.markCreated(id)
		} else {
			run.markUpdated(id) // an existing application with the same job id was returned
		}
	}
	run.addFacts(map[string]any{"company": company, "role": role, "status": a.Status, "interview_round": round, "interview_type": itype,
		"external_job_id": jobID, "action": "create"}, *a.Confidence)
	return map[string]any{"ok": true, "outcome": res.Outcome, "replayed": res.Replayed, "application": appBrief(res.Application), "dropped_fields": dropped}, nil
}

type updateStatusArgs struct {
	ApplicationID   string   `json:"application_id"`
	NewStatus       string   `json:"new_status"`
	InterviewRound  *int     `json:"interview_round"`
	InterviewType   string   `json:"interview_type"`
	ScheduledFor    string   `json:"scheduled_for"`
	Deadline        string   `json:"deadline"`
	Summary         string   `json:"summary"`
	Confidence      *float64 `json:"confidence"`
	EvidenceExcerpt string   `json:"evidence_excerpt"`
	ExpectedVersion *int64   `json:"expected_version"`
}

func (t *tools) updateStatus(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a updateStatusArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	if te := run.requireKnown(a.ApplicationID); te != nil {
		return nil, te
	}
	if te := checkStatus(a.NewStatus); te != nil {
		return nil, te
	}
	if te := run.checkStatusSupport(a.NewStatus); te != nil {
		return nil, te
	}
	if te := checkConfidence(a.Confidence); te != nil {
		return nil, te
	}
	round, itype, te := checkInterview(a.InterviewRound, a.InterviewType)
	if te != nil {
		return nil, te
	}
	sched, te := parseTime("scheduled_for", a.ScheduledFor)
	if te != nil {
		return nil, te
	}
	dl, te := parseTime("deadline", a.Deadline)
	if te != nil {
		return nil, te
	}
	dropped := []string{}
	if sched != nil && !run.dateStated(sched.AsTime()) {
		sched = nil
		dropped = append(dropped, "scheduled_for")
	}
	if dl != nil && !run.dateStated(dl.AsTime()) {
		dl = nil
		dropped = append(dropped, "deadline")
	}
	if te := run.claimStatus(a.ApplicationID, a.NewStatus); te != nil {
		return nil, te
	}
	if te := run.reserveMutation(a.ApplicationID); te != nil {
		return nil, te
	}
	in := &applicationv1.UpdateApplicationStatusRequest{
		UserId: run.UserID, ApplicationId: a.ApplicationID, NewStatus: a.NewStatus, InterviewRound: round, InterviewType: itype,
		EventTime: run.eventTime(), ScheduledFor: sched, Deadline: dl, Summary: run.stripUngroundedURLs(cleanText(a.Summary, 300)),
		Evidence: run.evidence(a.EvidenceExcerpt), Confidence: *a.Confidence, Actor: "ai", ExpectedVersion: a.ExpectedVersion,
	}
	// One status change per (email, application): independent of model-authored fields (round, type, summary), so a
	// retried run replays the first change and can never apply a contradicting one.
	in.IdempotencyKey = run.key("update_application_status", struct{ A string }{a.ApplicationID})
	res, err := t.app.UpdateApplicationStatus(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	switch res.Outcome {
	case "conflict":
		return map[string]any{"ok": false, "code": CodeConflict, "message": "the application changed; its current state is attached",
			"application": appBrief(res.Application)}, nil
	case "applied", "recorded":
		run.markUpdated(a.ApplicationID)
		run.addFacts(map[string]any{"status": a.NewStatus, "interview_round": round, "interview_type": itype, "action": "status"}, *a.Confidence)
	}
	return map[string]any{"ok": true, "outcome": res.Outcome, "replayed": res.Replayed, "application": appBrief(res.Application), "dropped_fields": dropped}, nil
}

type recordEventArgs struct {
	ApplicationID   string   `json:"application_id"`
	EventType       string   `json:"event_type"`
	Summary         string   `json:"summary"`
	ScheduledFor    string   `json:"scheduled_for"`
	Deadline        string   `json:"deadline"`
	InterviewType   string   `json:"interview_type"`
	InterviewRound  *int     `json:"interview_round"`
	RecruiterName   string   `json:"recruiter_name"`
	RecruiterEmail  string   `json:"recruiter_email"`
	Confidence      *float64 `json:"confidence"`
	EvidenceExcerpt string   `json:"evidence_excerpt"`
}

func (t *tools) recordEvent(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a recordEventArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	if te := run.requireKnown(a.ApplicationID); te != nil {
		return nil, te
	}
	if !eventTypeRe.MatchString(a.EventType) {
		return nil, &toolErr{Code: CodeInvalid, Msg: "event_type must be a snake_case label"}
	}
	summary := run.stripUngroundedURLs(cleanText(a.Summary, 300))
	if summary == "" {
		return nil, &toolErr{Code: CodeInvalid, Msg: "summary is required"}
	}
	if te := checkConfidence(a.Confidence); te != nil {
		return nil, te
	}
	round, itype, te := checkInterview(a.InterviewRound, a.InterviewType)
	if te != nil {
		return nil, te
	}
	sched, te := parseTime("scheduled_for", a.ScheduledFor)
	if te != nil {
		return nil, te
	}
	dl, te := parseTime("deadline", a.Deadline)
	if te != nil {
		return nil, te
	}
	rname, remail := cleanText(a.RecruiterName, 120), strings.ToLower(cleanText(a.RecruiterEmail, 200))
	if rname != "" && !run.grounded(rname) {
		rname = ""
	}
	if remail != "" && !run.grounded(remail) {
		remail = ""
	}
	if sched != nil && !run.dateStated(sched.AsTime()) {
		sched = nil
	}
	if dl != nil && !run.dateStated(dl.AsTime()) {
		dl = nil
	}
	if te := run.reserveMutation(a.ApplicationID); te != nil {
		return nil, te
	}
	in := &applicationv1.RecordApplicationEventRequest{
		UserId: run.UserID, ApplicationId: a.ApplicationID, EventType: a.EventType, Summary: summary, EventTime: run.eventTime(),
		ScheduledFor: sched, Deadline: dl, InterviewType: itype, InterviewRound: round, Evidence: run.evidence(a.EvidenceExcerpt),
		Confidence: *a.Confidence, Actor: "ai", RecruiterName: rname, RecruiterEmail: remail,
	}
	// One event per (email, application, event type): the free-text summary is not part of the key, so a retried run
	// that words it differently replays instead of duplicating history.
	in.IdempotencyKey = run.key("record_application_event", struct{ A, E string }{a.ApplicationID, a.EventType})
	res, err := t.app.RecordApplicationEvent(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	if res.Outcome != "noop" {
		run.markUpdated(a.ApplicationID)
		run.addFacts(map[string]any{"event_type": a.EventType, "interview_round": round, "interview_type": itype, "action": "event"}, *a.Confidence)
	}
	return map[string]any{"ok": true, "outcome": res.Outcome, "replayed": res.Replayed, "event_id": res.EventId}, nil
}

type taskArgs struct {
	ApplicationID string `json:"application_id"`
	Kind          string `json:"kind"`
	Title         string `json:"title"`
	DueAt         string `json:"due_at"`
	DueKind       string `json:"due_kind"`
}

func (t *tools) createTask(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a taskArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	if te := run.requireKnown(a.ApplicationID); te != nil {
		return nil, te
	}
	if !taskKinds[a.Kind] {
		return nil, &toolErr{Code: CodeInvalid, Msg: "kind is not allowed"}
	}
	title := run.stripUngroundedURLs(cleanText(a.Title, 200))
	if title == "" {
		return nil, &toolErr{Code: CodeInvalid, Msg: "title is required"}
	}
	due, te := parseTime("due_at", a.DueAt)
	if te != nil {
		return nil, te
	}
	dueKind := a.DueKind
	switch {
	case due == nil:
		dueKind = "none"
	case dueKind == "":
		dueKind = "suggested"
	case dueKind != "explicit" && dueKind != "suggested":
		return nil, &toolErr{Code: CodeInvalid, Msg: "due_kind must be explicit or suggested"}
	}
	if dueKind == "explicit" && !run.dateStated(due.AsTime()) {
		dueKind = "suggested" // an "explicit" deadline must be stated in the email
	}
	if te := run.reserveMutation(a.ApplicationID); te != nil {
		return nil, te
	}
	in := &applicationv1.CreateApplicationTaskRequest{UserId: run.UserID, ApplicationId: a.ApplicationID, Kind: a.Kind, Title: title,
		DueAt: due, DueKind: dueKind, Evidence: run.evidence("")}
	dueDay := ""
	if due != nil {
		dueDay = due.AsTime().Format("2006-01-02")
	}
	in.IdempotencyKey = run.key("create_application_task", struct{ A, K, D string }{a.ApplicationID, a.Kind, dueDay})
	res, err := t.app.CreateApplicationTask(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	if res.Outcome != "noop" {
		run.markUpdated(a.ApplicationID)
	}
	return map[string]any{"ok": true, "outcome": res.Outcome, "replayed": res.Replayed, "task_id": res.TaskId}, nil
}

type reviewArgs struct {
	Kind            string   `json:"kind"`
	Reason          string   `json:"reason"`
	CandidateIDs    []string `json:"candidate_ids"`
	ProposedCompany string   `json:"proposed_company"`
	ProposedRole    string   `json:"proposed_role"`
	ProposedStatus  string   `json:"proposed_status"`
}

func (t *tools) requestReview(ctx context.Context, run *Run, req mcp.CallToolRequest) (any, *toolErr) {
	var a reviewArgs
	if te := decode(req, &a); te != nil {
		return nil, te
	}
	if !reviewKinds[a.Kind] {
		return nil, &toolErr{Code: CodeInvalid, Msg: "kind is not allowed"}
	}
	reason := run.stripUngroundedURLs(cleanText(a.Reason, 300))
	if reason == "" {
		return nil, &toolErr{Code: CodeInvalid, Msg: "reason is required"}
	}
	if len(a.CandidateIDs) > 10 {
		return nil, &toolErr{Code: CodeInvalid, Msg: "at most 10 candidates"}
	}
	for _, id := range a.CandidateIDs {
		if te := run.requireKnown(id); te != nil {
			return nil, &toolErr{Code: CodeInvalid, Msg: "candidate_ids must come from find_applications in this run"}
		}
	}
	if a.ProposedStatus != "" {
		if te := checkStatus(a.ProposedStatus); te != nil {
			return nil, te
		}
	}
	pc, pr := cleanText(a.ProposedCompany, 200), cleanText(a.ProposedRole, 200)
	if pc != "" && !run.grounded(pc) {
		pc = ""
	}
	if pr != "" && !run.grounded(pr) {
		pr = ""
	}
	in := &applicationv1.RequestManualReviewRequest{UserId: run.UserID, OrchestratorInstanceId: run.InstanceID, Kind: a.Kind, Reason: reason,
		CandidateIds: a.CandidateIDs, Evidence: run.evidence(""), ProposedCompany: pc, ProposedRole: pr, ProposedStatus: a.ProposedStatus}
	in.IdempotencyKey = run.key("request_manual_review", struct {
		K string
		C []string
	}{a.Kind, a.CandidateIDs})
	res, err := t.app.RequestManualReview(ctx, in)
	if err != nil {
		return nil, grpcErr(err)
	}
	if res.ReviewItemId != "" {
		run.markReview(res.ReviewItemId)
	}
	run.addFacts(map[string]any{"company": pc, "role": pr, "status": a.ProposedStatus, "action": "review", "review_kind": a.Kind}, 0)
	return map[string]any{"ok": true, "outcome": res.Outcome, "replayed": res.Replayed, "review_item_id": res.ReviewItemId}, nil
}
