package extract

import (
	"strings"
	"time"

	commonv1 "orchhub/internal/gen/commonv1"
)

// Message is the extractor's view of one email (converted from commonv1.EmailMessage at the service edge).
type Message struct {
	ID           string
	ThreadID     string
	InternalDate time.Time
	From         string
	To           string
	Subject      string
	Snippet      string
	Body         string
	Labels       []string
}

// Options selects and configures the model provider.
type Options struct {
	LLMProvider          string // fake | openai | anthropic | ollama
	LLMModel             string
	LLMAPIKey            string
	LLMBaseURL           string
	LLMReasoningEffort   string // openai: ""/auto (model default) | omit | none|minimal|low|medium|high|xhigh
	LLMAllowEmailContent bool   // data-policy gate for external providers
}

func FromProto(m *commonv1.EmailMessage) Message {
	out := Message{ID: m.GetMessageId(), ThreadID: m.GetThreadId(), From: m.GetFrom(), To: m.GetTo(), Subject: m.GetSubject(),
		Snippet: m.GetSnippet(), Body: m.GetBody(), Labels: m.GetLabels()}
	if m.GetInternalDate() != nil {
		out.InternalDate = m.GetInternalDate().AsTime()
	}
	return out
}

var jobWords = []string{"application", "applied", "interview", "assessment", "challenge", "candidacy", "recruiter", "offer",
	"next steps", "unfortunately", "position", "hiring", "talent", "role", "career", "job"}

// LooksJobRelated is a cheap local pre-filter so unrelated mail never reaches the LLM.
func LooksJobRelated(m Message) bool {
	h := strings.ToLower(m.Subject + " " + m.Snippet + " " + m.From)
	for _, w := range jobWords {
		if strings.Contains(h, w) {
			return true
		}
	}
	return false
}
