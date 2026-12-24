package application

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "orchhub/internal/gen/applicationv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/pgtest"
)

var t0 = time.Now().UTC().Add(-72 * time.Hour).Truncate(time.Second)

type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	store *Store
	srv   *Server
	user  uuid.UUID // the main user
	inst  uuid.UUID
	acct  uuid.UUID
	seq   int
}

func newEnv(t *testing.T) *env {
	t.Helper()
	p := pgtest.Pool(t, migrationsFS, "migrations")
	st := &Store{Pool: p, MaxPageSize: 50}
	return &env{t: t, pool: p, store: st, srv: &Server{Store: st}, user: uuid.New(), inst: uuid.New(), acct: uuid.New()}
}

func (e *env) ctx() context.Context { return context.Background() }

func (e *env) key() string { e.seq++; return fmt.Sprintf("k-%d", e.seq) }

func tp(t time.Time) *timestamppb.Timestamp { return timestamppb.New(t) }

func ev(msg, thread string, at time.Time) *pb.Evidence {
	return &pb.Evidence{SourceType: "email", MessageId: msg, ThreadId: thread, Subject: "subject " + msg, ReceivedAt: tp(at)}
}

func (e *env) evFor(msg, thread string, at time.Time) *pb.Evidence {
	x := ev(msg, thread, at)
	x.AccountId = e.acct.String()
	return x
}

// create makes an application for the main user.
func (e *env) create(company, role, st string, at time.Time) *pb.Application {
	e.t.Helper()
	return e.createFor(e.user, company, role, st, at, "", "")
}

func (e *env) createFor(user uuid.UUID, company, role, st string, at time.Time, thread, extID string) *pb.Application {
	e.t.Helper()
	k := e.key()
	r, err := e.srv.CreateApplication(e.ctx(), &pb.CreateApplicationRequest{UserId: user.String(), OrchestratorInstanceId: e.inst.String(), IdempotencyKey: k,
		Company: company, Role: role, Status: st, EventTime: tp(at), Evidence: e.evFor("m-"+k, thread, at), Confidence: 0.9, SourceAccountId: e.acct.String(),
		SourceAccountEmail: "me@example.com", ExternalJobId: extID})
	if err != nil {
		e.t.Fatalf("create %s: %v", company, err)
	}
	return r.Application
}

func (e *env) setStatus(app *pb.Application, st string, at time.Time) *pb.MutationResult {
	e.t.Helper()
	return e.setStatusFor(e.user, app.Id, st, at, nil)
}

func (e *env) setStatusFor(user uuid.UUID, appID, st string, at time.Time, expected *int64) *pb.MutationResult {
	e.t.Helper()
	k := e.key()
	r, err := e.srv.UpdateApplicationStatus(e.ctx(), &pb.UpdateApplicationStatusRequest{UserId: user.String(), ApplicationId: appID, IdempotencyKey: k, NewStatus: st,
		EventTime: tp(at), Evidence: e.evFor("m-"+k, "", at), Confidence: 0.9, ExpectedVersion: expected, Summary: "to " + st})
	if err != nil {
		e.t.Fatalf("status %s: %v", st, err)
	}
	return r
}

func (e *env) get(id string) *pb.ApplicationDetail {
	e.t.Helper()
	d, err := e.srv.GetApplication(e.ctx(), &pb.GetApplicationRequest{UserId: e.user.String(), ApplicationId: id, EventLimit: 100})
	if err != nil {
		e.t.Fatal(err)
	}
	return d
}

func code(err error) codes.Code { return status.Code(err) }

func wantCode(t *testing.T, err error, c codes.Code, what string) {
	t.Helper()
	if code(err) != c {
		t.Fatalf("%s: want %v, got %v (%v)", what, c, code(err), err)
	}
}

// outboxEvents returns every event written to the outbox, oldest first.
func (e *env) outboxEvents() []*eventsv1.Envelope {
	e.t.Helper()
	rows, err := e.pool.Query(e.ctx(), `SELECT payload FROM outbox ORDER BY id`)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventsv1.Envelope
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			e.t.Fatal(err)
		}
		var env eventsv1.Envelope
		if err := proto.Unmarshal(b, &env); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, &env)
	}
	return out
}

func (e *env) count(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.ctx(), sql, args...).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}
