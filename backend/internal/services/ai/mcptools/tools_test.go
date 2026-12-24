package mcptools_test

import (
	"context"
	"testing"
	"time"

	"orchhub/internal/services/ai/aitest"
	"orchhub/internal/services/ai/mcptools"
)

const (
	userA = "11111111-1111-1111-1111-111111111111"
	userB = "22222222-2222-2222-2222-222222222222"
)

type fx struct {
	app *aitest.App
	c   *mcptools.Caller
}

func newFx(t *testing.T) *fx {
	t.Helper()
	app := aitest.NewApp()
	c, err := mcptools.Connect(context.Background(), mcptools.New(app))
	if err != nil {
		t.Fatal(err)
	}
	return &fx{app, c}
}

const body = "Thank you for applying for the Backend Software Engineer role at Acme. Reference ACM-7."

func run(user, msgID string) *mcptools.Run {
	return mcptools.NewRun(mcptools.RunContext{UserID: user, InstanceID: "i", AccountID: "a", ExecutionID: "e", RunID: "r", MessageID: msgID,
		ThreadID: "t", Subject: "Thanks", ReceivedAt: time.Now().Add(-time.Hour)}, "Acme <jobs@acme.com>", "Thanks", body, "")
}

func (f *fx) call(r *mcptools.Run, name string, args map[string]any) mcptools.Result {
	return f.c.Call(context.Background(), r, name, args)
}

func create(extra map[string]any) map[string]any {
	a := map[string]any{"company": "Acme", "role": "Backend Software Engineer", "status": "APPLIED", "confidence": 0.9}
	for k, v := range extra {
		a[k] = v
	}
	return a
}

func TestSevenToolsExposedWithStrictSchemas(t *testing.T) {
	f := newFx(t)
	if len(f.c.Specs()) != 7 {
		t.Fatalf("%d tools", len(f.c.Specs()))
	}
	for _, s := range f.c.Specs() {
		if !contains(string(s.Schema), `"additionalProperties":false`) {
			t.Fatalf("%s: schema not strict", s.Name)
		}
		for _, banned := range []string{"user_id", "orchestrator_instance_id", "sql"} {
			if contains(string(s.Schema), `"`+banned+`"`) {
				t.Fatalf("%s exposes %s", s.Name, banned)
			}
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestNoRunInContextIsForbidden(t *testing.T) {
	f := newFx(t)
	r := f.c.Call(context.Background(), nil, "find_applications", map[string]any{})
	if r.OK || r.Code != mcptools.CodeForbidden {
		t.Fatalf("%+v", r)
	}
}

func TestUnknownAndForbiddenArguments(t *testing.T) {
	f := newFx(t)
	r := run(userA, "m1")
	for _, extra := range []map[string]any{{"user_id": userB}, {"orchestrator_instance_id": "x"}, {"sql": "drop table x"}, {"source_message_id": "other"}} {
		res := f.call(r, "create_application", create(extra))
		if res.OK || res.Code != mcptools.CodeInvalid {
			t.Fatalf("%v accepted: %+v", extra, res)
		}
	}
	if f.app.Count(userA) != 0 || f.app.Count(userB) != 0 {
		t.Fatal("rejected calls must not write")
	}
}

func TestCreateRulesAndProvenance(t *testing.T) {
	f := newFx(t)
	r := run(userA, "m1")
	// the company must be grounded in the email
	if res := f.call(r, "create_application", create(map[string]any{"company": "Initech"})); res.OK || res.Code != mcptools.CodeInvalid {
		t.Fatalf("%+v", res)
	}
	if res := f.call(r, "create_application", create(map[string]any{"status": "TELEPORTED"})); res.OK {
		t.Fatalf("invalid status accepted: %+v", res)
	}
	if res := f.call(r, "create_application", create(map[string]any{"confidence": 7.0})); res.OK {
		t.Fatalf("bad confidence accepted")
	}
	// ungrounded optional fields are dropped (never fabricated), the application is still created
	res := f.call(r, "create_application", create(map[string]any{"external_job_id": "FAKE-999", "job_url": "https://evil.example/x"}))
	if !res.OK {
		t.Fatalf("%+v", res)
	}
	a := f.app.Find(userA, "Acme", "")
	if a == nil || a.App.ExternalJobId != "" || a.App.JobUrl != "" {
		t.Fatalf("fabricated fields stored: %+v", a)
	}
	if a.App.SourceAccountId != "a" {
		t.Fatalf("context not injected server side: %+v", a.App)
	}
}

func TestProvenanceUnseenIdsRejected(t *testing.T) {
	f := newFx(t)
	f.call(run(userB, "mb"), "create_application", create(nil))
	vic := f.app.Find(userB, "Acme", "").App.Id
	r := run(userA, "m1")
	// ids never returned to this run (random or another user's) cannot be used
	for _, id := range []string{vic, "00000000-0000-0000-0000-000000000000", "not-an-id"} {
		for name, args := range map[string]map[string]any{
			"get_application":           {"application_id": id},
			"update_application_status": {"application_id": id, "new_status": "OFFER", "confidence": 1.0},
			"record_application_event":  {"application_id": id, "event_type": "note", "summary": "x", "confidence": 1.0},
			"create_application_task":   {"application_id": id, "kind": "respond", "title": "x"},
			"request_manual_review":     {"kind": "ambiguous_match", "reason": "x", "candidate_ids": []string{id}},
		} {
			if res := f.call(r, name, args); res.OK {
				t.Fatalf("%s accepted unseen id %s", name, id)
			}
		}
	}
	if f.app.Find(userB, "Acme", "").App.Status != "APPLIED" {
		t.Fatal("foreign application changed")
	}
}

func TestBudgets(t *testing.T) {
	f := newFx(t)
	r := run(userA, "m1")
	if !f.call(r, "create_application", create(nil)).OK {
		t.Fatal("first create")
	}
	if res := f.call(r, "create_application", create(map[string]any{"role": "Other"})); res.OK || res.Code != mcptools.CodeBudget {
		t.Fatalf("second create: %+v", res)
	}
	id := f.app.Find(userA, "Acme", "").App.Id
	// the application is known to this run (created by it); mutations are capped at 3 per application
	ok := 0
	for i := 0; i < 5; i++ {
		res := f.call(r, "record_application_event", map[string]any{"application_id": id, "event_type": "note", "summary": "n", "confidence": 0.5})
		if res.OK {
			ok++
		} else if res.Code != mcptools.CodeBudget {
			t.Fatalf("unexpected %+v", res)
		}
	}
	if ok > 3 {
		t.Fatalf("%d mutations allowed on one application", ok)
	}
}

func TestCallBudgetCapsTotalCalls(t *testing.T) {
	f := newFx(t)
	r := run(userA, "m1")
	var last mcptools.Result
	for i := 0; i < 9; i++ {
		last = f.call(r, "find_applications", map[string]any{"company": "Acme"})
	}
	if last.OK || last.Code != mcptools.CodeBudget {
		t.Fatalf("9th call: %+v", last)
	}
}

func TestOutcomeReflectsWhatHappened(t *testing.T) {
	f := newFx(t)
	r := run(userA, "m1")
	f.call(r, "create_application", create(nil))
	if o, _, _ := r.Outcome(); o != "created" {
		t.Fatal(o)
	}
	if o, _, _ := run(userA, "m2").Outcome(); o != "no_change" {
		t.Fatal("untouched run must be no_change")
	}
}
