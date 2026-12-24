// Package mcptools exposes the application-tracking tools of the AI agent as an MCP server (mark3labs/mcp-go)
// backed by Application Service gRPC operations. It is the only way automated processing changes application data.
//
// Trust model (docs/mcp-tools.md):
//   - the authenticated user / orchestrator / account / execution / source message are bound to a *Run by the AI
//     Service and travel in the Go context — they are never tool parameters and the model cannot choose them;
//   - tool arguments are decoded strictly (unknown or identifier-like arguments are rejected);
//   - application ids must have been returned to the same run (provenance);
//   - idempotency keys are derived server-side from (account, message, tool, canonical arguments);
//   - per-run budgets bound what a (possibly manipulated) model can do;
//   - email content is only used here for grounding checks and is never stored.
package mcptools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	applicationv1 "orchhub/internal/gen/applicationv1"
	"orchhub/internal/services/ai/extract"
)

// Limits are the per-run budgets.
type Limits struct {
	MaxCalls           int // all tool calls
	MaxCreates         int // create_application
	MaxMutationsPerApp int // update_application_status + record_application_event + create_application_task per application
}

var DefaultLimits = Limits{MaxCalls: 8, MaxCreates: 1, MaxMutationsPerApp: 3}

// RunContext is the server-side identity and source of one agent run.
type RunContext struct {
	UserID       string
	InstanceID   string
	AccountID    string
	AccountEmail string
	ExecutionID  string
	RunID        string
	MessageID    string
	ThreadID     string
	Subject      string
	ReceivedAt   time.Time
}

// Run is the mutable per-run state (budgets, provenance, outcome). Create one per processed email.
type Run struct {
	RunContext
	Limits Limits

	hay        string // lower-cased email text, in memory only, for grounding
	signals    []string
	suspicious bool
	statusFor  map[string]string // application id -> status this run already set (no contradicting second change)

	mu       sync.Mutex
	known    map[string]bool
	calls    int
	creates  int
	perApp   map[string]int
	created  bool
	updated  bool
	review   bool
	appID    string
	reviewID string
	facts    map[string]any
	conf     float64
}

// NewRun binds the run context. text is the email text used ONLY for grounding checks (never stored).
func NewRun(rc RunContext, from, subject, body, snippet string) *Run {
	r := &Run{RunContext: rc, Limits: DefaultLimits, known: map[string]bool{}, perApp: map[string]int{}, facts: map[string]any{},
		statusFor: map[string]string{}, hay: strings.ToLower(from + " " + subject + " " + body + " " + snippet)}
	r.signals = InjectionSignals(r.hay)
	r.suspicious = len(r.signals) > 0
	return r
}

// Suspicious reports whether the email contained text addressed to an AI agent (prompt-injection signals) and the
// names of the signals found (never the text).
func (r *Run) Suspicious() (bool, []string) { return r.suspicious, append([]string(nil), r.signals...) }

// claimStatus records the status this run sets on an application. A second, different status for the same
// application within one email is a contradiction and refused.
func (r *Run) claimStatus(appID, status string) *toolErr {
	r.mu.Lock()
	defer r.mu.Unlock()
	if prev, ok := r.statusFor[appID]; ok && prev != status {
		return &toolErr{Code: CodeConflict, Msg: "this email already set a different status on this application; one email supports one status change"}
	}
	r.statusFor[appID] = status
	return nil
}

// checkStatusSupport applies the high-impact status rules (textual support, and withheld from suspicious runs).
func (r *Run) checkStatusSupport(status string) *toolErr {
	if !highImpact[status] {
		return nil
	}
	if r.suspicious {
		return &toolErr{Code: CodeForbidden, Msg: "this email contains text addressed to an AI agent; status " + status + " cannot be applied automatically. Use request_manual_review"}
	}
	if !statusSupported(r.hay, status) {
		return &toolErr{Code: CodeInvalid, Msg: "the email text does not support status " + status}
	}
	return nil
}

type ctxKey struct{}

// WithRun attaches the run to ctx; the tool handlers read it from there (server-side injection).
func WithRun(ctx context.Context, r *Run) context.Context { return context.WithValue(ctx, ctxKey{}, r) }
func runFrom(ctx context.Context) *Run                    { r, _ := ctx.Value(ctxKey{}).(*Run); return r }

// ---- budgets / provenance ----

func (r *Run) begin(tool string) *toolErr {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.calls >= r.Limits.MaxCalls {
		return &toolErr{Code: CodeBudget, Msg: "tool call budget for this email is exhausted"}
	}
	r.calls++
	return nil
}

func (r *Run) reserveCreate() *toolErr {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.creates >= r.Limits.MaxCreates {
		return &toolErr{Code: CodeBudget, Msg: "at most one application may be created per email"}
	}
	r.creates++
	return nil
}

func (r *Run) reserveMutation(appID string) *toolErr {
	r.mu.Lock()
	defer r.mu.Unlock()
	limit := r.Limits.MaxMutationsPerApp
	if r.suspicious && limit > 1 {
		limit = 1 // a manipulated-looking email gets at most one change per application
	}
	if r.perApp[appID] >= limit {
		return &toolErr{Code: CodeBudget, Msg: "mutation budget for this application is exhausted"}
	}
	r.perApp[appID]++
	return nil
}

func (r *Run) know(ids ...string) {
	r.mu.Lock()
	for _, id := range ids {
		if id != "" {
			r.known[id] = true
		}
	}
	r.mu.Unlock()
}

func (r *Run) knows(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.known[id]
}

// ToolCalls is the number of tool calls this run has made.
func (r *Run) ToolCalls() int { r.mu.Lock(); defer r.mu.Unlock(); return r.calls }

// ---- outcome ----

func (r *Run) markCreated(appID string) {
	r.mu.Lock()
	r.created, r.appID = true, appID
	r.mu.Unlock()
}
func (r *Run) markUpdated(appID string) {
	r.mu.Lock()
	r.updated = true
	if r.appID == "" {
		r.appID = appID
	}
	r.mu.Unlock()
}
func (r *Run) markReview(id string) {
	r.mu.Lock()
	r.review, r.reviewID = true, id
	r.mu.Unlock()
}

// Outcome summarises what the run did: created > updated > review > no_change.
func (r *Run) Outcome() (outcome, applicationID, reviewItemID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.created:
		outcome = "created"
	case r.updated:
		outcome = "updated"
	case r.review:
		outcome = "review"
	default:
		outcome = "no_change"
	}
	return outcome, r.appID, r.reviewID
}

func (r *Run) addFacts(kv map[string]any, confidence float64) {
	r.mu.Lock()
	for k, v := range kv {
		if v != nil && v != "" && v != 0 {
			r.facts[k] = v
		}
	}
	if confidence > r.conf {
		r.conf = confidence
	}
	r.mu.Unlock()
}

// Facts returns the validated structured fields the run established (what is persisted in
// ai.extraction_results) and the confidence. Empty when the run changed nothing.
func (r *Run) Facts() (map[string]any, float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]any, len(r.facts))
	for k, v := range r.facts {
		out[k] = v
	}
	return out, r.conf
}

// ---- keys / evidence ----

// key derives the idempotency key: sha256(account | message | tool | canonical(arguments)).
func (r *Run) key(tool string, args any) string {
	b, _ := json.Marshal(args) // structs marshal with a fixed field order -> canonical
	h := sha256.Sum256([]byte(r.AccountID + "|" + r.MessageID + "|" + tool + "|" + string(b)))
	return hex.EncodeToString(h[:])
}

// evidence is attached by the server from the email being processed; the model only contributes an optional short
// excerpt, kept only if it really occurs in the email.
func (r *Run) evidence(excerpt string) *applicationv1.Evidence {
	ev := &applicationv1.Evidence{SourceType: "email", AccountId: r.AccountID, MessageId: r.MessageID, ThreadId: r.ThreadID, Subject: r.Subject}
	if !r.ReceivedAt.IsZero() {
		ev.ReceivedAt = timestamppb.New(r.ReceivedAt)
	}
	if e := cleanText(excerpt, 200); e != "" && extract.Grounded(r.hay, e) {
		ev.Excerpt = e
	}
	return ev
}

func (r *Run) eventTime() *timestamppb.Timestamp {
	if r.ReceivedAt.IsZero() {
		return nil
	}
	return timestamppb.New(r.ReceivedAt)
}

func (r *Run) grounded(s string) bool { return extract.Grounded(r.hay, s) }
