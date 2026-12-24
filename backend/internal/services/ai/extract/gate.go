package extract

import (
	"context"
	"errors"
)

// ErrContentGate: mailbox content may not be sent to an external model provider until policy review.
var ErrContentGate = errors.New("LLM_ALLOW_EMAIL_CONTENT is false: Gmail content will not be sent to an external model provider. " +
	"Verify Google API user-data policy and your model provider's data terms, then set LLM_ALLOW_EMAIL_CONTENT=true")

// Gated wraps an extractor and refuses to run until the operator explicitly allows email content
// to leave the system.
type Gated struct {
	Inner Extractor
	Allow bool
}

func (g Gated) Model() string { return g.Inner.Model() }
func (g Gated) Ready() error {
	if !g.Allow {
		return ErrContentGate
	}
	return g.Inner.Ready()
}
func (g Gated) Extract(ctx context.Context, m Message) (*Extraction, error) {
	if err := g.Ready(); err != nil {
		return nil, err
	}
	return g.Inner.Extract(ctx, m)
}
