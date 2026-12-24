// Package gmail contains the read-only Gmail client abstraction, a real Google implementation,
// a deterministic fake for tests/dev, and the MCP server that exposes Gmail tools.
package gmail

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

type MessageRef struct {
	ID       string `json:"id"`
	ThreadID string `json:"thread_id"`
}

type Message struct {
	ID           string    `json:"id"`
	ThreadID     string    `json:"thread_id"`
	InternalDate time.Time `json:"internal_date"`
	From         string    `json:"from"`
	To           string    `json:"to"`
	Subject      string    `json:"subject"`
	Snippet      string    `json:"snippet"`
	Body         string    `json:"body"` // plain text, truncated; never persisted by OrchHub
	Labels       []string  `json:"labels"`
}

type SearchPage struct {
	Refs      []MessageRef `json:"refs"`
	NextToken string       `json:"next_token"`
}

type HistoryPage struct {
	Added        []MessageRef `json:"added"`
	NewHistoryID string       `json:"new_history_id"`
	NextToken    string       `json:"next_token"`
}

// Client is the read-only provider surface. No send/modify/delete operations exist by design.
type Client interface {
	Profile(ctx context.Context) (email, historyID string, err error)
	Search(ctx context.Context, query, pageToken string, pageSize int) (*SearchPage, error)
	GetMessage(ctx context.Context, id string) (*Message, error)
	GetThread(ctx context.Context, id string) ([]Message, error)
	History(ctx context.Context, startHistoryID, pageToken string) (*HistoryPage, error)
}

var (
	ErrAuth           = errors.New("gmail: authorization invalid or expired")
	ErrHistoryExpired = errors.New("gmail: history id expired")
	ErrNotFound       = errors.New("gmail: not found")
)

// RateLimitError signals provider throttling; callers should retry after RetryAfter.
type RateLimitError struct{ RetryAfter time.Duration }

func (e *RateLimitError) Error() string {
	return fmt.Sprintf("gmail: rate limited, retry after %s", e.RetryAfter)
}

// ProviderError is a transient (5xx / network) provider failure.
type ProviderError struct {
	Status int
	Msg    string
}

func (e *ProviderError) Error() string {
	return fmt.Sprintf("gmail: provider error %d: %s", e.Status, e.Msg)
}

// JobQuery builds the Gmail search used to find potentially job-related mail since `after`.
func JobQuery(after time.Time) string {
	q := `(application OR applied OR "thank you for applying" OR interview OR assessment OR "coding challenge" OR ` +
		`"your candidacy" OR recruiter OR "job offer" OR "offer letter" OR "next steps" OR "unfortunately" OR ` +
		`"position" OR "hiring team" OR "talent acquisition" OR "online assessment") ` +
		`-in:spam -in:trash -category:promotions -category:social`
	if !after.IsZero() {
		q += fmt.Sprintf(" after:%d", after.Unix())
	}
	return q
}

var jobWords = []string{"application", "applied", "interview", "assessment", "challenge", "candidacy", "recruiter", "offer",
	"next steps", "unfortunately", "position", "hiring", "talent", "role", "career", "job"}

// LooksJobRelated is a cheap local pre-filter used for incremental changes (history lists every new
// message, not just job mail) so unrelated mail never reaches the LLM.
func LooksJobRelated(m Message) bool {
	h := strings.ToLower(m.Subject + " " + m.Snippet + " " + m.From)
	for _, w := range jobWords {
		if strings.Contains(h, w) {
			return true
		}
	}
	return false
}
