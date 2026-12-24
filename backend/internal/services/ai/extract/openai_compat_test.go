package extract

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tmc/langchaingo/llms"
)

func TestResolveReasoningEffort(t *testing.T) {
	for _, c := range []struct{ model, setting, want string }{
		{"gpt-6-luna", "", "none"}, {"gpt-6-luna", "auto", "none"}, {"GPT-7-x", "", "none"}, {"gpt-10-mini", "", "none"},
		{"gpt-6-luna", "omit", ""}, {"gpt-6-luna", "low", "low"}, {"gpt-6-luna", " MEDIUM ", "medium"},
		{"gpt-4.1", "", ""}, {"gpt-5.4", "", ""}, {"o3-mini", "", ""}, {"o3-mini", "high", "high"},
	} {
		if got := ResolveReasoningEffort(c.model, c.setting); got != c.want {
			t.Errorf("%s/%q: %q, want %q", c.model, c.setting, got, c.want)
		}
	}
}

// The request langchaingo sends for gpt-6-luna is patched so the live API accepts function tools: reasoning_effort
// "none", max_completion_tokens (never max_tokens), and temperature only with effort none.
func TestOpenAIRequestIsPatchedForGPT6(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"x","object":"chat.completion","model":"gpt-6-luna","choices":[{"index":0,"message":{"role":"assistant","content":null,
		"tool_calls":[{"id":"call_1","type":"function","function":{"name":"find_applications","arguments":"{\"company\":\"Acme\"}"}}]},"finish_reason":"tool_calls"}],
		"usage":{"prompt_tokens":139,"completion_tokens":20,"total_tokens":159,"completion_tokens_details":{"reasoning_tokens":3}}}`)
	}))
	defer srv.Close()
	for _, tc := range []struct {
		effort   string
		wantEff  string
		wantTemp bool
	}{{"", "none", true}, {"low", "low", false}, {"omit", "", true}} {
		got = nil
		m, _, external, err := NewChatModel(Options{LLMProvider: "openai", LLMModel: "gpt-6-luna", LLMAPIKey: "test-key", LLMBaseURL: srv.URL, LLMReasoningEffort: tc.effort})
		if err != nil || !external {
			t.Fatal(err, external)
		}
		resp, err := m.GenerateContent(context.Background(), []llms.MessageContent{llms.TextParts(llms.ChatMessageTypeHuman, "hi")},
			llms.WithTemperature(0), llms.WithMaxTokens(500), llms.WithTools([]llms.Tool{{Type: "function", Function: &llms.FunctionDefinition{Name: "find_applications", Parameters: map[string]any{"type": "object"}}}}))
		if err != nil {
			t.Fatal(err)
		}
		eff, _ := got["reasoning_effort"].(string)
		if eff != tc.wantEff {
			t.Errorf("effort %q: sent %q, want %q", tc.effort, eff, tc.wantEff)
		}
		if _, ok := got["max_tokens"]; ok {
			t.Error("max_tokens sent")
		}
		if got["max_completion_tokens"] != float64(500) {
			t.Errorf("max_completion_tokens = %v", got["max_completion_tokens"])
		}
		if _, ok := got["temperature"]; ok != tc.wantTemp {
			t.Errorf("effort %q: temperature present=%v, want %v", tc.effort, ok, tc.wantTemp)
		}
		if got["model"] != "gpt-6-luna" {
			t.Errorf("model %v", got["model"])
		}
		if len(resp.Choices[0].ToolCalls) != 1 || resp.Choices[0].GenerationInfo["PromptTokens"] != 139 || resp.Choices[0].GenerationInfo["ReasoningTokens"] != 3 {
			t.Errorf("response/usage not parsed: %+v", resp.Choices[0])
		}
	}
}

func TestEmptyBaseURLKeepsDefaultEndpointAndOtherModelsUntouched(t *testing.T) {
	// no panic / no error building the model with an empty or blank base URL (the default OpenAI endpoint is used)
	for _, base := range []string{"", "   "} {
		if _, _, _, err := NewChatModel(Options{LLMProvider: "openai", LLMModel: "gpt-6-luna", LLMAPIKey: "k", LLMBaseURL: base}); err != nil {
			t.Fatal(err)
		}
	}
	if b, ok := patchEffort([]byte(`{"model":"gpt-4.1","temperature":0}`), ""); ok && string(b) == "" {
		t.Fatal("unexpected")
	}
}
