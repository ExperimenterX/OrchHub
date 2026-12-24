package notify_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/pgtest"
	"orchhub/internal/services/gateway"
	"orchhub/internal/services/gateway/notify"
)

func TestTranslateTopicsMatchFrontendPrefixes(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{&eventsv1.SyncStateChanged{Status: "completed"}, "sync.completed"},
		{&eventsv1.SyncStateChanged{Status: "failed"}, "sync.failed"},
		{&eventsv1.SyncStateChanged{Status: "queued"}, "sync.progress"},
		{&eventsv1.InstanceChanged{InstanceId: "i"}, "orchestrator.updated"},
		{&eventsv1.SyncStateChanged{Status: "running"}, "sync.started"},
		{&eventsv1.SyncListingProgress{}, "sync.progress"},
		{&eventsv1.ApplicationChanged{Change: "created"}, "application.created"},
		{&eventsv1.ApplicationChanged{Change: "status_changed"}, "application.status_changed"},
		{&eventsv1.ApplicationChanged{Change: "weird"}, "application.updated"},
		{&eventsv1.ApplicationTaskChanged{}, "task.updated"},
		{&eventsv1.ReviewQueueChanged{}, "review.created"},
		{&eventsv1.ReviewQueueChanged{Change: "resolved"}, "review.resolved"},
		{&eventsv1.EmailProcessingCompleted{}, "processing.progress"},
		{&eventsv1.AccountStatusChanged{Status: "expired"}, "orchestrator.updated"},
	}
	for _, c := range cases {
		ns := notify.Translate(c.in.(proto.Message))
		if len(ns) == 0 || ns[0].Topic != c.want {
			t.Errorf("%T: got %v want %s", c.in, ns, c.want)
		}
	}
	for _, internal := range []proto.Message{&eventsv1.EmailDiscovered{}, &eventsv1.EmailProcessingStarted{}, &eventsv1.EmailProcessingFailed{}, &eventsv1.SyncRequested{}} {
		if notify.Translate(internal) != nil {
			t.Errorf("internal pipeline event %T must not reach the UI", internal)
		}
	}
}

func TestEnvelopeContextAddsInstanceID(t *testing.T) {
	env, _ := events.NewScoped("application", "u", "c", events.Scope{InstanceID: "inst-1"}, &eventsv1.ApplicationChanged{ApplicationId: "a", Change: "created"})
	ns := notify.TranslateEnvelope(env)
	if len(ns) != 1 || ns[0].Payload["instance_id"] != "inst-1" || ns[0].Payload["application_id"] != "a" {
		t.Fatalf("payload must carry the ids needed to refetch: %v", ns)
	}
}

func TestApplyIsIdempotentAndSkipsUnknownUsers(t *testing.T) {
	pool := pgtest.Pool(t, gateway.Migrations, "migrations")
	ctx := context.Background()
	u := uuid.New()
	pool.Exec(ctx, `INSERT INTO users(id,email) VALUES($1,'a@example.com')`, u)
	s := &notify.Store{Pool: pool}

	env, err := events.New("application", u.String(), "corr", &eventsv1.ApplicationChanged{ApplicationId: "a1", Change: "updated"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ { // redelivery
		if err := s.Apply(ctx, env); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	pool.QueryRow(ctx, `SELECT count(*) FROM notifications WHERE user_id=$1`, u).Scan(&n)
	if n != 1 {
		t.Fatalf("duplicate delivery produced %d notifications", n)
	}
	ghost, _ := events.New("application", uuid.NewString(), "c", &eventsv1.ApplicationChanged{Change: "created"})
	if err := s.Apply(ctx, ghost); err != nil {
		t.Fatal(err)
	}
	pool.QueryRow(ctx, `SELECT count(*) FROM notifications`).Scan(&n)
	if n != 1 {
		t.Fatalf("event for a deleted/unknown user must be dropped, got %d rows", n)
	}
}
