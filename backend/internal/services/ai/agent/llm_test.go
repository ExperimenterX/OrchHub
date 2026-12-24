package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/tmc/langchaingo/llms"

	"orchhub/internal/services/ai/agent"
	"orchhub/internal/services/ai/extract"
)

// fakeLLM replays scripted chat responses and records what it was sent.
type fakeLLM struct {
	replies []*llms.ContentResponse
	seen    [][]llms.MessageContent
	tools   int
}

func (f *fakeLLM) GenerateContent(_ context.Context, m []llms.MessageContent, o ...llms.CallOption) (*llms.ContentResponse, error) {
	var opts llms.CallOptions
	for _, fn := range o {
		fn(&opts)
	}
	f.tools = len(opts.Tools)
	f.seen = append(f.seen, m)
	r := f.replies[0]
	f.replies = f.replies[1:]
	return r, nil
}
func (f *fakeLLM) Call(context.Context, string, ...llms.CallOption) (string, error) { return "", nil }

func toolReply(id, name string, args any) *llms.ContentResponse {
	b, _ := json.Marshal(args)
	return &llms.ContentResponse{Choices: []*llms.ContentChoice{{ToolCalls: []llms.ToolCall{{ID: id, Type: "function", FunctionCall: &llms.FunctionCall{Name: name, Arguments: string(b)}}}}}}
}

func TestLLMToolCallingFlow(t *testing.T) {
	f := &fakeLLM{replies: []*llms.ContentResponse{
		toolReply("c1", "find_applications", map[string]any{"company": "Acme"}),
		toolReply("c2", "create_application", map[string]any{"company": "Acme", "role": "Backend Software Engineer", "status": "APPLIED", "confidence": 0.9}),
		{Choices: []*llms.ContentChoice{{Content: "done"}}},
	}}
	e := newEnv(t, &agent.LLM{M: f, ModelID: "fake-llm", Allow: true})
	res, _ := e.run(userA, acme("t", day(-3), "Thank you for applying", "Thank you for applying for the Backend Software Engineer role at Acme."))
	if res.Outcome != "created" || e.app.Count(userA) != 1 || res.Model != "fake-llm" {
		t.Fatalf("%+v", res)
	}
	if f.tools != 7 {
		t.Fatalf("%d tools offered", f.tools)
	}
	// 3rd request carries: system, human, (AI call, tool response) x2
	if n := len(f.seen[2]); n != 6 {
		t.Fatalf("history has %d messages", n)
	}
	if f.seen[2][3].Role != llms.ChatMessageTypeTool {
		t.Fatalf("tool result not fed back: %v", f.seen[2][3].Role)
	}
}

func TestLLMUnparseableArgumentsRejectedByTools(t *testing.T) {
	f := &fakeLLM{replies: []*llms.ContentResponse{
		{Choices: []*llms.ContentChoice{{ToolCalls: []llms.ToolCall{{ID: "x", Type: "function", FunctionCall: &llms.FunctionCall{Name: "create_application", Arguments: "{not json"}}}}}},
		{Choices: []*llms.ContentChoice{{Content: "gave up"}}},
	}}
	e := newEnv(t, &agent.LLM{M: f, ModelID: "fake-llm", Allow: true})
	res, _ := e.run(userA, acme("t", day(-3), "Hello", "Hello from Acme"))
	if res.Outcome != "no_change" || e.app.Count(userA) != 0 {
		t.Fatalf("%+v", res)
	}
}

func TestExternalLLMIsGated(t *testing.T) {
	l := &agent.LLM{M: &fakeLLM{}, ModelID: "gpt", External: true}
	if err := l.Ready(); !errors.Is(err, extract.ErrContentGate) {
		t.Fatalf("%v", err)
	}
	l.Allow = true
	if l.Ready() != nil {
		t.Fatal("allowed external model must be ready")
	}
	if (&agent.LLM{M: &fakeLLM{}, External: false}).Ready() != nil {
		t.Fatal("local model needs no gate")
	}
}
