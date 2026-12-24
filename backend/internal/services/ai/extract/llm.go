package extract

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/tmc/langchaingo/llms"
	"github.com/tmc/langchaingo/llms/anthropic"
	"github.com/tmc/langchaingo/llms/ollama"
	"github.com/tmc/langchaingo/llms/openai"
)

// LLM extracts via a LangChain (langchaingo) chat model. The provider is chosen by configuration so
// the model decision can be made later without code changes.
type LLM struct {
	model llms.Model
	name  string
	json  bool
}

func (l *LLM) Model() string { return l.name }
func (l *LLM) Ready() error  { return nil }

func (l *LLM) Extract(ctx context.Context, m Message) (*Extraction, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	opts := []llms.CallOption{llms.WithTemperature(0), llms.WithMaxTokens(900)}
	if l.json {
		opts = append(opts, llms.WithJSONMode())
	}
	// No tools are supplied to the model: it can only return text, which we parse and validate.
	resp, err := l.model.GenerateContent(ctx, []llms.MessageContent{
		llms.TextParts(llms.ChatMessageTypeSystem, SystemPrompt),
		llms.TextParts(llms.ChatMessageTypeHuman, BuildUserPrompt(m)),
	}, opts...)
	if err != nil {
		return nil, fmt.Errorf("llm call: %w", err)
	}
	if len(resp.Choices) == 0 {
		return nil, fmt.Errorf("%w: empty response", ErrInvalid)
	}
	return ParseAndValidate(resp.Choices[0].Content, m)
}

// NewChatModel builds the configured langchaingo chat model. external is true when mailbox content would be sent to
// a third party (openai/anthropic) and therefore needs the LLM_ALLOW_EMAIL_CONTENT gate; ollama is local.
func NewChatModel(c Options) (m llms.Model, name string, external bool, err error) {
	switch strings.ToLower(c.LLMProvider) {
	case "openai":
		o := []openai.Option{openai.WithToken(c.LLMAPIKey), openai.WithHTTPClient(openAIHTTPClient(c.LLMModel, c.LLMReasoningEffort))}
		if c.LLMModel != "" {
			o = append(o, openai.WithModel(c.LLMModel))
		}
		if base := strings.TrimSpace(c.LLMBaseURL); base != "" { // empty = the default OpenAI endpoint
			o = append(o, openai.WithBaseURL(base))
		}
		m, err = openai.New(o...)
		return m, "openai:" + c.LLMModel, true, err
	case "anthropic":
		o := []anthropic.Option{anthropic.WithToken(c.LLMAPIKey)}
		if c.LLMModel != "" {
			o = append(o, anthropic.WithModel(c.LLMModel))
		}
		if c.LLMBaseURL != "" {
			o = append(o, anthropic.WithBaseURL(c.LLMBaseURL))
		}
		m, err = anthropic.New(o...)
		return m, "anthropic:" + c.LLMModel, true, err
	case "ollama":
		o := []ollama.Option{ollama.WithModel(c.LLMModel)}
		if c.LLMBaseURL != "" {
			o = append(o, ollama.WithServerURL(c.LLMBaseURL))
		}
		m, err = ollama.New(o...)
		return m, "ollama:" + c.LLMModel, false, err
	}
	return nil, "", false, fmt.Errorf("unknown LLM_PROVIDER %q (openai|anthropic|ollama)", c.LLMProvider)
}

// New builds the configured extractor (used for the synchronous Extract preview). Providers other than
// "fake"/"ollama" send mailbox content to a third party, so they are wrapped in the content-policy gate.
func New(c Options) (Extractor, error) {
	p := strings.ToLower(c.LLMProvider)
	if p == "fake" || p == "" {
		return Heuristic{}, nil
	}
	m, name, external, err := NewChatModel(c)
	if err != nil {
		return nil, err
	}
	l := &LLM{model: m, name: name, json: p == "openai"}
	if external {
		return Gated{Inner: l, Allow: c.LLMAllowEmailContent}, nil
	}
	return l, nil // local model: content stays on the user's infrastructure
}
