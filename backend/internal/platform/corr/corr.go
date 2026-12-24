// Package corr carries the correlation id (request / sync-job id) through contexts, gRPC metadata and events.
package corr

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"
)

type key struct{}

const Header = "x-correlation-id"

func With(ctx context.Context, id string) context.Context { return context.WithValue(ctx, key{}, id) }

func From(ctx context.Context) string {
	if v, ok := ctx.Value(key{}).(string); ok {
		return v
	}
	return ""
}

// Ensure returns a context that has a correlation id (generating one if needed) and the id.
func Ensure(ctx context.Context) (context.Context, string) {
	if id := From(ctx); id != "" {
		return ctx, id
	}
	id := uuid.NewString()
	return With(ctx, id), id
}

// FromIncoming reads the id from incoming gRPC metadata.
func FromIncoming(ctx context.Context) string {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if v := md.Get(Header); len(v) > 0 {
			return v[0]
		}
	}
	return ""
}
