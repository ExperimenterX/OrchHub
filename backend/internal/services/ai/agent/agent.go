// Package agent runs the email-processing agent loop: a Model decides which MCP tools to call, the AI Service executes
// them through mcptools (server-side context injection, provenance, budgets, validation) and feeds results back.
// The model never sees identifiers it could abuse and never talks to the Application Service directly.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"orchhub/internal/services/ai/extract"
	"orchhub/internal/services/ai/mcptools"
)

// ToolCall is one tool invocation requested by a model.
type ToolCall struct {
	ID   string
	Name string
	Args map[string]any
}

// Turn is one round trip: the calls a model made and the results it received.
type Turn struct {
	Calls   []ToolCall
	Results []mcptools.Result
}

// Conversation is what a Model sees. Message is only for deterministic (scripted) models; LLM models use
// System/User, where the email is an inert delimited data block.
type Conversation struct {
	Message extract.Message
	System  string
	User    string
	Tools   []mcptools.ToolSpec
	Turns   []Turn
}

// Step is a model decision: tool calls, or (no calls) the end of the run.
type Step struct {
	Calls []ToolCall
	Text  string
	Usage Usage // provider-reported tokens for this call (zero for deterministic models)
}

// Model decides the next step. Implementations must be stateless between calls (the Conversation carries history).
type Model interface {
	Name() string
	// Ready reports whether mailbox content may be given to this model (data-policy gate).
	Ready() error
	Next(ctx context.Context, c *Conversation) (*Step, error)
}

// ErrPolicy: the model exceeded the step budget (a looping or manipulated model). Permanent for this email.
var ErrPolicy = errors.New("agent policy violation")

// TransientError: a tool hit an infrastructure failure; the pipeline retries the whole run (tools are idempotent).
type TransientError struct{ Tool, Msg string }

func (e *TransientError) Error() string { return fmt.Sprintf("tool %s unavailable: %s", e.Tool, e.Msg) }

// Result is the outcome of one run.
type Result struct {
	Outcome       string // created | updated | review | no_change   ("irrelevant" is decided before the agent runs)
	ApplicationID string
	ReviewItemID  string
	ToolCalls     int
	Model         string
	Facts         map[string]any // validated structured fields only
	Confidence    float64
	Trace         *Trace // structured execution trace (no email or model text)
}

// InputLimits bound what is sent to a model (zero = default).
type InputLimits struct {
	MaxBodyChars    int // default 12000
	MaxSubjectChars int // default 300
	MaxFromChars    int // default 300
}

// Agent drives a Model over the tools.
type Agent struct {
	Model       Model
	Tools       *mcptools.Caller
	MaxSteps    int              // model turns per email (default 5)
	TokenBudget int              // total provider tokens per email across all model calls; 0 = unlimited
	ToolLimits  *mcptools.Limits // per-email tool budgets; nil = mcptools.DefaultLimits
	Input       InputLimits
	Log         *slog.Logger // nil = slog.Default()
}

func (a *Agent) Name() string { return a.Model.Name() }

// Ready gates processing (LLM_ALLOW_EMAIL_CONTENT for external providers).
func (a *Agent) Ready() error { return a.Model.Ready() }

// Run processes one email. run carries the server-injected identity; msg is the email (in memory only).
func (a *Agent) Run(ctx context.Context, run *mcptools.Run, msg extract.Message) (*Result, error) {
	max := a.MaxSteps
	if max == 0 {
		max = 5
	}
	log := a.Log
	if log == nil {
		log = slog.Default()
	}
	if a.ToolLimits != nil {
		run.Limits = *a.ToolLimits
	}
	tr := newTrace(a.Model.Name())
	if sus, sig := run.Suspicious(); sus {
		tr.Signals = sig
		log.Warn("agent: email contains text addressed to an AI agent; high-impact changes withheld", "run_id", run.RunID, "signals", sig)
	}
	conv := &Conversation{Message: msg, System: SystemPrompt, User: BuildUserPromptLimited(msg, a.Input), Tools: a.Tools.Specs()}
	var used Usage
	fail := func(err error) (*Result, error) {
		log.Warn("agent run failed", "run_id", run.RunID, "model", tr.Model, "err", err.Error(), "trace", string(tr.JSON()))
		return nil, err
	}
	for step := 0; ; step++ {
		if step >= max {
			return fail(fmt.Errorf("%w: model did not finish within %d steps", ErrPolicy, max))
		}
		if a.TokenBudget > 0 && used.Total >= a.TokenBudget {
			return fail(fmt.Errorf("%w: token budget of %d exhausted", ErrPolicy, a.TokenBudget))
		}
		t0 := time.Now()
		s, err := a.Model.Next(ctx, conv)
		if err != nil {
			tr.model(step, time.Since(t0), Usage{}, 0, err)
			return fail(err)
		}
		used.add(s.Usage)
		tr.model(step, time.Since(t0), s.Usage, len(s.Calls), nil)
		if len(s.Calls) == 0 {
			break
		}
		turn := Turn{Calls: s.Calls}
		for _, c := range s.Calls {
			t1 := time.Now()
			r := a.Tools.Call(ctx, run, c.Name, c.Args)
			tr.tool(step, c.Name, time.Since(t1), r.OK, r.Code)
			if r.Transient {
				return fail(&TransientError{Tool: c.Name, Msg: r.Message})
			}
			turn.Results = append(turn.Results, r)
		}
		conv.Turns = append(conv.Turns, turn)
	}
	out, appID, reviewID := run.Outcome()
	facts, conf := run.Facts()
	tr.Outcome = out
	log.Info("agent run", "run_id", run.RunID, "execution_id", run.ExecutionID, "model", tr.Model, "outcome", out,
		"model_calls", tr.Totals.ModelCalls, "tool_calls", tr.Totals.ToolCalls, "prompt_tokens", tr.Totals.PromptTokens,
		"completion_tokens", tr.Totals.CompletionToks, "reasoning_tokens", tr.Totals.ReasoningToks,
		"model_ms", tr.Totals.ModelLatencyMS, "tool_ms", tr.Totals.ToolLatencyMS, "injection_signals", len(tr.Signals))
	for _, st := range tr.Steps {
		log.Debug("agent step", "run_id", run.RunID, "i", st.Index, "kind", st.Kind, "name", st.Name, "ok", st.OK, "code", st.Code, "ms", st.LatencyMS)
	}
	return &Result{Outcome: out, ApplicationID: appID, ReviewItemID: reviewID, ToolCalls: run.ToolCalls(), Model: a.Model.Name(), Facts: facts, Confidence: conf, Trace: tr}, nil
}
