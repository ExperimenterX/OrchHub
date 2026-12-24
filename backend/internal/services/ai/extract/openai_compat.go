package extract

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"regexp"
	"strings"
)

// OpenAI compatibility for models that reject the classic chat parameters.
//
// Verified against the live API for gpt-6-luna: on /v1/chat/completions function tools are accepted only together with
// reasoning_effort "none" (otherwise HTTP 400 "Function tools with reasoning_effort are not supported ... use
// /v1/responses or set reasoning_effort to 'none'"); max_tokens is rejected in favour of max_completion_tokens (which
// langchaingo already sends); temperature 0 is accepted with effort "none". langchaingo's model table does not know
// the gpt-6 family, so it never sends reasoning_effort. effortTransport adds it to the request body.

var effortNoneModels = regexp.MustCompile(`(?i)^gpt-([6-9]|[1-9][0-9])`)

// ResolveReasoningEffort turns the LLM_REASONING_EFFORT setting into the value to send ("" = send nothing).
//
//	""/"auto"  the model's required default: "none" for the gpt-6+ family, nothing otherwise (o-series models reject "none";
//	           older chat models do not know the parameter)
//	"omit"     never send it
//	other      sent as given (none, minimal, low, medium, high, xhigh)
func ResolveReasoningEffort(model, setting string) string {
	switch s := strings.ToLower(strings.TrimSpace(setting)); s {
	case "", "auto":
		if effortNoneModels.MatchString(strings.TrimSpace(model)) {
			return "none"
		}
		return ""
	case "omit", "off", "default":
		return ""
	default:
		return s
	}
}

// effortTransport injects "reasoning_effort" into /chat/completions request bodies. When the effort is not "none" the
// temperature is removed too (reasoning requests only accept the default).
type effortTransport struct {
	base   http.RoundTripper
	effort string
}

func (t effortTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.effort != "" && req.Method == http.MethodPost && req.Body != nil && strings.HasSuffix(req.URL.Path, "/chat/completions") {
		raw, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
		if patched, ok := patchEffort(raw, t.effort); ok {
			raw = patched
		}
		req = req.Clone(req.Context())
		req.Body = io.NopCloser(bytes.NewReader(raw))
		req.ContentLength = int64(len(raw))
		req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(raw)), nil }
	}
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

func patchEffort(raw []byte, effort string) ([]byte, bool) {
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return nil, false
	}
	if _, set := m["reasoning_effort"]; !set {
		b, _ := json.Marshal(effort)
		m["reasoning_effort"] = b
	}
	if effort != "none" {
		delete(m, "temperature")
	}
	out, err := json.Marshal(m)
	return out, err == nil
}

func openAIHTTPClient(model, setting string) *http.Client {
	return &http.Client{Transport: effortTransport{effort: ResolveReasoningEffort(model, setting)}}
}
