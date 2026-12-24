// Package application is the Application Service: the system of record and the SINGLE write path for job
// applications (agent operations behind the MCP tools + user corrections), their append-only event history,
// contacts, tasks and the manual-review queue. Every statement filters by user_id.
package application

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "orchhub/internal/gen/applicationv1"
	"orchhub/internal/platform/corr"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
)

const (
	serviceName  = "application"
	consumerName = "application"
)

// Store holds the database access of the service. Methods return gRPC status errors for expected failures.
type Store struct {
	Pool        *pgxpool.Pool
	MaxPageSize int
}

func errInvalid(format string, a ...any) error { return status.Errorf(codes.InvalidArgument, format, a...) }
func errNotFound(what string) error            { return status.Errorf(codes.NotFound, "%s not found", what) }

func parseUUID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, errInvalid("%s must be a uuid", field)
	}
	return id, nil
}

func trunc(s string, n int) string {
	s = strings.TrimSpace(s)
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}

func nilIfEmpty(s string) *string {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	return &s
}

func tsPtr(t *timestamppb.Timestamp) *time.Time {
	if t == nil || (t.Seconds == 0 && t.Nanos == 0) {
		return nil
	}
	v := t.AsTime().UTC()
	return &v
}

// inTx runs fn in a transaction.
func (s *Store) inTx(ctx context.Context, fn func(tx pgx.Tx) error) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// emit stores an application-topic event in the outbox, atomically with the caller's transaction.
func emit(ctx context.Context, tx pg.DBTX, userID, instanceID uuid.UUID, payload proto.Message) error {
	sc := events.Scope{}
	if instanceID != uuid.Nil {
		sc.InstanceID = instanceID.String()
	}
	return outbox.EmitScoped(ctx, tx, serviceName, events.TopicApplication, userID.String(), corr.From(ctx), sc, payload)
}

// ---------------- evidence ----------------

type evidence struct {
	sourceType string // email | user | system
	accountID  *uuid.UUID
	messageID  string
	threadID   string
	subject    string
	excerpt    string
	receivedAt *time.Time
}

// evFromProto copies ONLY references (never bodies): subject and excerpt are truncated to 200 characters.
func evFromProto(e *pb.Evidence, defaultType string) evidence {
	out := evidence{sourceType: defaultType}
	if e == nil {
		return out
	}
	switch e.SourceType {
	case "email", "user", "system":
		out.sourceType = e.SourceType
	}
	if id, err := uuid.Parse(e.AccountId); err == nil {
		out.accountID = &id
	}
	out.messageID, out.threadID = trunc(e.MessageId, 255), trunc(e.ThreadId, 255)
	out.subject, out.excerpt = trunc(e.Subject, 200), trunc(e.Excerpt, 200)
	out.receivedAt = tsPtr(e.ReceivedAt)
	return out
}

func (e evidence) proto() *pb.Evidence {
	var acc string
	if e.accountID != nil {
		acc = e.accountID.String()
	}
	return &pb.Evidence{SourceType: e.sourceType, AccountId: acc, MessageId: e.messageID, ThreadId: e.threadID, Subject: e.subject, Excerpt: e.excerpt, ReceivedAt: ts(e.receivedAt)}
}

// ---------------- idempotency ----------------

// idemBegin serialises operations on one (user, key) and returns the stored result when the key was seen before.
// A key reused for a different operation is rejected.
func idemBegin(ctx context.Context, tx pgx.Tx, user uuid.UUID, key, op string) (*pb.MutationResult, error) {
	if strings.TrimSpace(key) == "" {
		return nil, errInvalid("idempotency_key is required")
	}
	if len(key) > 255 {
		return nil, errInvalid("idempotency_key too long")
	}
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, user.String()+":"+key); err != nil {
		return nil, err
	}
	var storedOp string
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT operation, result FROM idempotency_keys WHERE user_id=$1 AND key=$2`, user, key).Scan(&storedOp, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if storedOp != op {
		return nil, errInvalid("idempotency_key was already used for operation %q", storedOp)
	}
	var res pb.MutationResult
	if err := protojson.Unmarshal(raw, &res); err != nil {
		return nil, err
	}
	res.Replayed = true
	return &res, nil
}

func idemSave(ctx context.Context, tx pgx.Tx, user uuid.UUID, key, op string, res *pb.MutationResult) error {
	raw, err := protojson.Marshal(res)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO idempotency_keys(user_id,key,operation,result) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, user, key, op, raw)
	return err
}

// ---------------- loaders ----------------

func loadApp(ctx context.Context, q pg.DBTX, user, id uuid.UUID, forUpdate bool) (*App, error) {
	sql := `SELECT ` + appSelect + ` FROM job_applications a WHERE a.id=$1 AND a.user_id=$2`
	if forUpdate {
		sql += ` FOR UPDATE OF a`
	}
	a, err := scanApp(q.QueryRow(ctx, sql, id, user))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errNotFound("application")
	}
	return a, err
}

// bump persists a changed application row: version+1, updated_at.
func bump(ctx context.Context, tx pg.DBTX, user, id uuid.UUID, set string, args ...any) (int64, error) {
	args = append([]any{id, user}, args...)
	var v int64
	err := tx.QueryRow(ctx, `UPDATE job_applications SET `+set+`, version=version+1, updated_at=now() WHERE id=$1 AND user_id=$2 RETURNING version`, args...).Scan(&v)
	return v, err
}

type eventIn struct {
	userID        uuid.UUID
	appID         uuid.UUID
	eventType     string
	statusFrom    string
	statusTo      string
	statusApplied bool
	interviewType string
	round         int32
	occurredAt    time.Time
	summary       string
	scheduledFor  *time.Time
	deadline      *time.Time
	ev            evidence
	confidence    float64
	actor         string
	idemKey       string
}

func insertEvent(ctx context.Context, tx pg.DBTX, e eventIn) (uuid.UUID, error) {
	id := uuid.New()
	var round *int32
	if e.round > 0 {
		round = &e.round
	}
	if e.confidence < 0 {
		e.confidence = 0
	}
	if e.confidence > 1 {
		e.confidence = 1
	}
	_, err := tx.Exec(ctx, `INSERT INTO application_events(id,user_id,application_id,event_type,status_from,status_to,status_applied,interview_type,interview_round,
		occurred_at,summary,scheduled_for,deadline,source_type,source_account_id,source_message_id,source_thread_id,source_subject,source_received_at,
		evidence_excerpt,confidence,actor,idempotency_key)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23)`,
		id, e.userID, e.appID, e.eventType, nilIfEmpty(e.statusFrom), nilIfEmpty(e.statusTo), e.statusApplied, nilIfEmpty(e.interviewType), round,
		e.occurredAt, trunc(e.summary, 500), e.scheduledFor, e.deadline, e.ev.sourceType, e.ev.accountID, nilIfEmpty(e.ev.messageID), nilIfEmpty(e.ev.threadID),
		nilIfEmpty(e.ev.subject), e.ev.receivedAt, nilIfEmpty(e.ev.excerpt), float32(e.confidence), e.actor, nilIfEmpty(e.idemKey))
	return id, err
}

func upsertContact(ctx context.Context, tx pg.DBTX, user, app uuid.UUID, name, email string) error {
	name, email = trunc(name, 200), strings.ToLower(trunc(email, 320))
	if name == "" && email == "" {
		return nil
	}
	_, err := tx.Exec(ctx, `INSERT INTO application_contacts(id,user_id,application_id,name,email) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`,
		uuid.New(), user, app, name, email)
	return err
}

func mustJSON(v any) []byte { b, _ := json.Marshal(v); return b }

func validActor(a, def string) (string, error) {
	if a == "" {
		return def, nil
	}
	switch a {
	case "ai", "user", "system":
		return a, nil
	}
	return "", errInvalid("actor must be ai, user or system")
}

func validConfidence(c float64) error {
	if c < 0 || c > 1 {
		return errInvalid("confidence must be within [0,1]")
	}
	return nil
}

func fmtErr(err error) error { return fmt.Errorf("application: %w", err) }
