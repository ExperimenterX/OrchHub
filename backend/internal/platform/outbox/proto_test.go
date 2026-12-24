package outbox_test

import (
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
)

func protoUnmarshal(b []byte, e *eventsv1.Envelope) error { return proto.Unmarshal(b, e) }
