// Package events wraps and unwraps the Kafka Envelope. Payload types are discovered by reflection on the
// Envelope's `payload` oneof, so adding an event to events.proto needs no change here.
package events

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "orchhub/internal/gen/eventsv1"
)

// Topics: one per producing service.
const (
	TopicGateway       = "orchhub.gateway.v1"
	TopicOrchestration = "orchhub.orchestration.v1"
	TopicEmail         = "orchhub.integrations.v1" // produced by the Email Integration Service
	TopicAI            = "orchhub.ai.v1"
	TopicApplication   = "orchhub.applications.v1"
	TopicDLQ           = "orchhub.dlq.v1"
)

// SchemaVersion is stamped on every envelope (package orchhub.events.v1).
const SchemaVersion = 1

// Scope is the orchestrator context carried by an event (both fields optional).
type Scope struct{ InstanceID, ExecutionID string }

var AllTopics = []string{TopicGateway, TopicOrchestration, TopicEmail, TopicAI, TopicApplication}

// New wraps payload in an Envelope.
func New(producer, userID, correlationID string, payload proto.Message) (*eventsv1.Envelope, error) {
	return NewScoped(producer, userID, correlationID, Scope{}, payload)
}

// NewScoped wraps payload in an Envelope carrying the orchestrator instance / execution context.
func NewScoped(producer, userID, correlationID string, sc Scope, payload proto.Message) (*eventsv1.Envelope, error) {
	env := &eventsv1.Envelope{
		EventId: uuid.NewString(), Producer: producer, UserId: userID, CorrelationId: correlationID,
		OccurredAt: timestamppb.New(time.Now().UTC()), SchemaVersion: SchemaVersion,
		OrchestratorInstanceId: sc.InstanceID, ExecutionId: sc.ExecutionID,
	}
	m := env.ProtoReflect()
	od := m.Descriptor().Oneofs().ByName("payload")
	pd := payload.ProtoReflect().Descriptor()
	for i := 0; i < od.Fields().Len(); i++ {
		f := od.Fields().Get(i)
		if f.Message() != nil && f.Message().FullName() == pd.FullName() {
			m.Set(f, protoreflect.ValueOfMessage(payload.ProtoReflect()))
			env.Type = string(f.Message().Name())
			return env, nil
		}
	}
	return nil, fmt.Errorf("%s is not a member of Envelope.payload", pd.FullName())
}

// Payload returns the typed message carried by env (nil if the envelope is empty).
func Payload(env *eventsv1.Envelope) proto.Message {
	m := env.ProtoReflect()
	od := m.Descriptor().Oneofs().ByName("payload")
	f := m.WhichOneof(od)
	if f == nil {
		return nil
	}
	return m.Get(f).Message().Interface()
}
