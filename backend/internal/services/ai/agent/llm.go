package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/tmc/langchaingo/llms"

	"orchhub/internal/services/ai/extract"
)

// LLM is a langchaingo tool-calling chat model (openai | anthropic | ollama). The conversation is rebuilt from the turn
// history on every call, so the model object is stateless. External providers are held behind the content-policy gate
// (LLM_ALLOW_EMAIL_CONTENT), exactly like the extractor.
type LLM struct {
	M        llms.Model
	ModelID  string
	External bool // mailbox content leaves the system
	Allow    bool // LLM_ALLOW_EMAIL_CONTENT

	MaxTokens int           // output token cap per call (default 1500)
	Timeout   time.Duration // per model call (default 90s)
}

// NewLLM builds the configured provider model.
func NewLLM(o extract.Options) (*LLM, error) {
	m, name, external, err := extract.NewChatModel(o)
	if err != nil {
		return nil, err
	}
	return &LLM{M: m, ModelID: name, External: external, Allow: o.LLMAllowEmailContent}, nil
}

func (l *LLM) Name() string { return l.ModelID }

func (l *LLM) Ready() error {
	if l.External && !l.Allow {
		return extract.ErrContentGate
	}
	return nil
}

func (l *LLM) Next(ctx context.Context, c *Conversation) (*Step, error) {
	if err := l.Ready(); err != nil {
		return nil, err
	}
	timeout, maxTok := l.Timeout, l.MaxTokens
	if timeout <= 0 {
		timeout = 90 * time.Second
	}
	if maxTok <= 0 {
		maxTok = 1500
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	msgs := []llms.MessageContent{
		llms.TextParts(llms.ChatMessageTypeSystem, c.System),
		llms.TextParts(llms.ChatMessageTypeHuman, c.User),
	}
	for _, t := range c.Turns {
		var calls []llms.ContentPart
		for _, tc := range t.Calls {
			args, _ := json.Marshal(tc.Args)
			calls = append(calls, llms.ToolCall{ID: tc.ID, Type: "function", FunctionCall: &llms.FunctionCall{Name: tc.Name, Arguments: string(args)}})
		}
		msgs = append(msgs, llms.MessageContent{Role: llms.ChatMessageTypeAI, Parts: calls})
		for i, tc := range t.Calls {
			msgs = append(msgs, llms.MessageContent{Role: llms.ChatMessageTypeTool, Parts: []llms.ContentPart{
				llms.ToolCallResponse{ToolCallID: tc.ID, Name: tc.Name, Content: t.Results[i].Raw}}})
		}
	}
	var tools []llms.Tool
	for _, sp := range c.Tools {
		var params map[string]any
		_ = json.Unmarshal(sp.Schema, &params)
		tools = append(tools, llms.Tool{Type: "function", Function: &llms.FunctionDefinition{Name: sp.Name, Description: sp.Description, Parameters: params}})
	}
	resp, err := l.M.GenerateContent(ctx, msgs, llms.WithTools(tools), llms.WithTemperature(0), llms.WithMaxTokens(maxTok))
	if err != nil {
		return nil, fmt.Errorf("llm call: %w", err)
	}
	if len(resp.Choices) == 0 {
		return nil, fmt.Errorf("llm call: empty response")
	}
	ch := resp.Choices[0]
	st := &Step{Text: ch.Content, Usage: usageOf(ch.GenerationInfo)}
	for i, tc := range ch.ToolCalls {
		if tc.FunctionCall == nil {
			continue
		}
		id := tc.ID
		if id == "" {
			id = fmt.Sprintf("call_%d_%d", len(c.Turns), i)
		}
		var args map[string]any
		if a := strings.TrimSpace(tc.FunctionCall.Arguments); a != "" {
			if err := json.Unmarshal([]byte(a), &args); err != nil {
				args = map[string]any{"_unparseable_arguments": true} // rejected by the strict tool decoder
			}
		}
		st.Calls = append(st.Calls, ToolCall{ID: id, Name: tc.FunctionCall.Name, Args: args})
	}
	return st, nil
}

// usageOf reads the provider-reported token counts langchaingo puts into GenerationInfo.
func usageOf(gi map[string]any) Usage {
	n := func(k string) int {
		switch v := gi[k].(type) {
		case int:
			return v
		case int64:
			return int(v)
		case float64:
			return int(v)
		}
		return 0
	}
	u := Usage{Prompt: n("PromptTokens"), Completion: n("CompletionTokens"), Total: n("TotalTokens"), Reasoning: n("ReasoningTokens")}
	if u.Total == 0 {
		u.Total = u.Prompt + u.Completion
	}
	return u
}
