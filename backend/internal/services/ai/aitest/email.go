package aitest

import (
	"context"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "orchhub/internal/gen/commonv1"
	emailv1 "orchhub/internal/gen/emailv1"
)

// Email is a fake Email Integration client serving GetMessage from memory.
type Email struct {
	emailv1.EmailIntegrationServiceClient
	mu    sync.Mutex
	Msgs  map[string]*commonv1.EmailMessage // by message id
	Err   error                             // returned for every call when set
	Calls int
}

func NewEmail(msgs ...*commonv1.EmailMessage) *Email {
	e := &Email{Msgs: map[string]*commonv1.EmailMessage{}}
	for _, m := range msgs {
		e.Msgs[m.MessageId] = m
	}
	return e
}

func (e *Email) GetMessage(_ context.Context, in *emailv1.GetMessageRequest, _ ...grpc.CallOption) (*emailv1.GetMessageResponse, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.Calls++
	if e.Err != nil {
		return nil, e.Err
	}
	m, ok := e.Msgs[in.MessageId]
	if !ok {
		return nil, status.Error(codes.NotFound, "message not found")
	}
	return &emailv1.GetMessageResponse{Message: m}, nil
}
