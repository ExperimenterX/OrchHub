package agent

import (
	"encoding/json"
	"time"
)

// Usage is the token accounting of one model call (what the provider reported).
type Usage struct{ Prompt, Completion, Total, Reasoning int }

func (u *Usage) add(o Usage) {
	u.Prompt += o.Prompt
	u.Completion += o.Completion
	u.Total += o.Total
	u.Reasoning += o.Reasoning
}

// TraceStep is one model call or one tool call. It carries names, outcome codes, latency and token counts only:
// never email text, never model text, never tool argument values.
type TraceStep struct {
	Index     int    `json:"i"`
	Kind      string `json:"k"` // model | tool
	Name      string `json:"n,omitempty"`
	OK        bool   `json:"ok"`
	Code      string `json:"code,omitempty"`
	LatencyMS int64  `json:"ms"`
	Prompt    int    `json:"pt,omitempty"`
	Completed int    `json:"ct,omitempty"`
	Reasoning int    `json:"rt,omitempty"`
	Calls     int    `json:"calls,omitempty"` // model steps: number of tool calls requested
}

// Totals are the run-level sums that are also stored as columns on ai.processing_runs.
type Totals struct {
	ModelCalls     int   `json:"model_calls"`
	ToolCalls      int   `json:"tool_calls"`
	PromptTokens   int   `json:"prompt_tokens"`
	CompletionToks int   `json:"completion_tokens"`
	ReasoningToks  int   `json:"reasoning_tokens"`
	TotalTokens    int   `json:"total_tokens"`
	ModelLatencyMS int64 `json:"model_latency_ms"`
	ToolLatencyMS  int64 `json:"tool_latency_ms"`
}

// Trace is the structured execution trace of one agent run.
type Trace struct {
	V       int         `json:"v"`
	Model   string      `json:"model"`
	Steps   []TraceStep `json:"steps"`
	Totals  Totals      `json:"totals"`
	Signals []string    `json:"injection_signals,omitempty"` // names of the injection phrases seen (not the text)
	Outcome string      `json:"outcome,omitempty"`
}

func newTrace(model string) *Trace { return &Trace{V: 1, Model: model} }

func (t *Trace) model(step int, d time.Duration, u Usage, calls int, err error) {
	ms := d.Milliseconds()
	t.Totals.ModelCalls++
	t.Totals.ModelLatencyMS += ms
	t.Totals.PromptTokens += u.Prompt
	t.Totals.CompletionToks += u.Completion
	t.Totals.ReasoningToks += u.Reasoning
	t.Totals.TotalTokens += u.Total
	t.Steps = append(t.Steps, TraceStep{Index: step, Kind: "model", OK: err == nil, LatencyMS: ms, Prompt: u.Prompt, Completed: u.Completion, Reasoning: u.Reasoning, Calls: calls})
}

func (t *Trace) tool(step int, name string, d time.Duration, ok bool, code string) {
	ms := d.Milliseconds()
	t.Totals.ToolCalls++
	t.Totals.ToolLatencyMS += ms
	t.Steps = append(t.Steps, TraceStep{Index: step, Kind: "tool", Name: name, OK: ok, Code: code, LatencyMS: ms})
}

// JSON is the compact form persisted on the run row.
func (t *Trace) JSON() []byte {
	if t == nil {
		return nil
	}
	b, _ := json.Marshal(t)
	return b
}
