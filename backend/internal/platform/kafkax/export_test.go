package kafkax

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

// ProcessForTest runs the record state machine without a broker (offset commit is the caller's concern).
func ProcessForTest(c *Consumer, ctx context.Context, r *kgo.Record) bool {
	c.init()
	return c.process(ctx, r)
}
