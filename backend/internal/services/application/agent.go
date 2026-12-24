package application

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	pb "orchhub/internal/gen/applicationv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
)

// Operations behind the MCP tools. Each mutation is idempotent on (user_id, idempotency_key), runs in one
// transaction with the outbox events it emits, and appends to the history instead of rewriting it.

const (
	opCreate = "create_application"
	opStatus = "update_application_status"
	opEvent  = "record_application_event"
	opTask   = "create_application_task"
	opReview = "request_manual_review"
)

var kindRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

func now() time.Time { return time.Now().UTC() }

func eventTimeOr(t *time.Time) time.Time {
	if t != nil {
		return *t
	}
	return now()
}

func result(outcome string, a *App) *pb.MutationResult {
	r := &pb.MutationResult{Outcome: outcome}
	if a != nil {
		r.Application = a.proto()
	}
	return r
}

// ---------------- FindApplications ----------------

type cand struct {
	basis map[string]bool
	score float64
}

// Find returns a bounded list of candidate applications using only indexed lookups: external job id / job url,
// email thread (application_events.source_thread_id), normalized company(+role), normalized role.
func (s *Store) Find(ctx context.Context, req *pb.FindApplicationsRequest) (*pb.FindApplicationsResponse, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	var inst *uuid.UUID
	if req.OrchestratorInstanceId != "" {
		id, err := parseUUID("orchestrator_instance_id", req.OrchestratorInstanceId)
		if err != nil {
			return nil, err
		}
		inst = &id
	}
	limit := int(req.Limit)
	if limit < 1 {
		limit = 5
	}
	if limit > 10 {
		limit = 10
	}
	cands := map[uuid.UUID]*cand{}
	add := func(id uuid.UUID, basis string, score float64) {
		c := cands[id]
		if c == nil {
			c = &cand{basis: map[string]bool{}}
			cands[id] = c
		}
		c.basis[basis] = true
		if score > c.score {
			c.score = score
		}
	}
	collect := func(sql string, args []any, fn func(rows pgx.Rows) error) error {
		rows, err := s.Pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			if err := fn(rows); err != nil {
				return err
			}
		}
		return rows.Err()
	}
	instSQL, instArgs := "", func(base []any) []any { return base }
	if inst != nil {
		instSQL = " AND orchestrator_instance_id = $%d"
		instArgs = func(base []any) []any { return append(base, *inst) }
	}
	instClause := func(n int) string {
		if inst == nil {
			return ""
		}
		return fmt.Sprintf(instSQL, n)
	}

	// 1. external job id / job url (partial index job_applications_extjob_idx / user_id leading scan)
	if v := strings.TrimSpace(req.ExternalJobId); v != "" {
		if err := collect(`SELECT id FROM job_applications WHERE user_id=$1 AND external_job_id=$2`+instClause(3)+` LIMIT 10`,
			instArgs([]any{user, v}), func(r pgx.Rows) error {
				var id uuid.UUID
				if err := r.Scan(&id); err != nil {
					return err
				}
				add(id, "external_job_id", 1.0)
				return nil
			}); err != nil {
			return nil, err
		}
	}
	if v := strings.TrimSpace(req.JobUrl); v != "" {
		if err := collect(`SELECT id FROM job_applications WHERE user_id=$1 AND job_url=$2`+instClause(3)+` LIMIT 10`,
			instArgs([]any{user, v}), func(r pgx.Rows) error {
				var id uuid.UUID
				if err := r.Scan(&id); err != nil {
					return err
				}
				add(id, "external_job_id", 1.0) // a job url identifies the posting just like an id
				return nil
			}); err != nil {
			return nil, err
		}
	}
	// 2. email thread (index application_events_thread_idx)
	var threads []string
	for _, t := range req.ThreadIds {
		if t = strings.TrimSpace(t); t != "" && len(threads) < 20 {
			threads = append(threads, t)
		}
	}
	if len(threads) > 0 {
		if err := collect(`SELECT application_id FROM application_events WHERE user_id=$1 AND source_thread_id = ANY($2)
			GROUP BY application_id ORDER BY max(occurred_at) DESC LIMIT 10`, []any{user, threads}, func(r pgx.Rows) error {
			var id uuid.UUID
			if err := r.Scan(&id); err != nil {
				return err
			}
			add(id, "thread", 0.95)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	// 3. normalized company (+ role)
	cn, rn := NormCompany(req.Company), NormRole(req.Role)
	if cn != "" {
		if err := collect(`SELECT id, role_norm FROM job_applications WHERE user_id=$1 AND company_norm=$2`+instClause(3)+`
			ORDER BY last_activity_at DESC NULLS LAST, id LIMIT 25`, instArgs([]any{user, cn}), func(r pgx.Rows) error {
			var id uuid.UUID
			var appRole *string
			if err := r.Scan(&id, &appRole); err != nil {
				return err
			}
			switch {
			case rn != "" && appRole != nil && *appRole != "":
				switch {
				case *appRole == rn:
					add(id, "company_role", 0.9)
				case RolesMatch(*appRole, rn):
					add(id, "company_role", 0.8)
				default:
					add(id, "company", 0.2) // same company, a different position
				}
			default:
				add(id, "company", 0.4) // role unknown on one side: cannot tell which position it is
			}
			return nil
		}); err != nil {
			return nil, err
		}
	} else if rn != "" {
		// 4. role only (no company in the email)
		if err := collect(`SELECT id FROM job_applications WHERE user_id=$1 AND role_norm=$2`+instClause(3)+` LIMIT 10`,
			instArgs([]any{user, rn}), func(r pgx.Rows) error {
				var id uuid.UUID
				if err := r.Scan(&id); err != nil {
					return err
				}
				add(id, "role_only", 0.3)
				return nil
			}); err != nil {
			return nil, err
		}
	}
	if len(cands) == 0 {
		return &pb.FindApplicationsResponse{}, nil
	}
	ids := make([]uuid.UUID, 0, len(cands))
	for id := range cands {
		ids = append(ids, id)
	}
	apps, err := s.byIDs(ctx, user, ids, inst)
	if err != nil {
		return nil, err
	}
	out := make([]*pb.Candidate, 0, len(apps))
	for id, a := range apps {
		c := cands[id]
		basis := make([]string, 0, len(c.basis))
		for b := range c.basis {
			basis = append(basis, b)
		}
		sort.Strings(basis)
		out = append(out, &pb.Candidate{Application: a.proto(), MatchBasis: basis, Score: c.score})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		li, lj := out[i].Application.LastActivityAt.AsTime(), out[j].Application.LastActivityAt.AsTime()
		if !li.Equal(lj) {
			return li.After(lj)
		}
		return out[i].Application.Id < out[j].Application.Id
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return &pb.FindApplicationsResponse{Candidates: out}, nil
}

// byIDs loads several of the user's applications in one query (optionally restricted to one instance).
func (s *Store) byIDs(ctx context.Context, user uuid.UUID, ids []uuid.UUID, inst *uuid.UUID) (map[uuid.UUID]*App, error) {
	out := map[uuid.UUID]*App{}
	if len(ids) == 0 {
		return out, nil
	}
	sql := `SELECT ` + appSelect + ` FROM job_applications a WHERE a.user_id=$1 AND a.id = ANY($2)`
	args := []any{user, ids}
	if inst != nil {
		sql += ` AND a.orchestrator_instance_id=$3`
		args = append(args, *inst)
	}
	rows, err := s.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		a, err := scanApp(rows)
		if err != nil {
			return nil, err
		}
		out[a.ID] = a
	}
	return out, rows.Err()
}

// ---------------- CreateApplication ----------------

func (s *Store) Create(ctx context.Context, req *pb.CreateApplicationRequest) (*pb.MutationResult, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	inst, err := parseUUID("orchestrator_instance_id", req.OrchestratorInstanceId)
	if err != nil {
		return nil, err
	}
	company := trunc(req.Company, 200)
	if company == "" || NormCompany(company) == "" {
		return nil, errInvalid("company is required")
	}
	st := normStatus(req.Status)
	if !ValidStatus(st) {
		return nil, errInvalid("status %q is not a supported status", req.Status)
	}
	if req.InterviewRound < 0 {
		return nil, errInvalid("interview_round must be positive")
	}
	if err := validConfidence(req.Confidence); err != nil {
		return nil, err
	}
	actor, err := validActor(req.Actor, "ai")
	if err != nil {
		return nil, err
	}
	var srcAcc *uuid.UUID
	if req.SourceAccountId != "" {
		id, err := parseUUID("source_account_id", req.SourceAccountId)
		if err != nil {
			return nil, err
		}
		srcAcc = &id
	}
	eventTime := eventTimeOr(tsPtr(req.EventTime))
	ev := evFromProto(req.Evidence, "email")
	var out *pb.MutationResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if prev, err := idemBegin(ctx, tx, user, req.IdempotencyKey, opCreate); err != nil || prev != nil {
			out = prev
			return err
		}
		// the same posting (external job id) for the same user+instance is the same application
		if ext := strings.TrimSpace(req.ExternalJobId); ext != "" {
			var existing uuid.UUID
			err := tx.QueryRow(ctx, `SELECT id FROM job_applications WHERE user_id=$1 AND orchestrator_instance_id=$2 AND external_job_id=$3 ORDER BY created_at LIMIT 1`,
				user, inst, ext).Scan(&existing)
			if err == nil {
				a, err := loadApp(ctx, tx, user, existing, false)
				if err != nil {
					return err
				}
				out = result("noop", a)
				out.Message = "an application with this external_job_id already exists"
				return idemSave(ctx, tx, user, req.IdempotencyKey, opCreate, out)
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		a, err := createAppTx(ctx, tx, createParams{user: user, inst: inst, company: company, role: req.Role, jobURL: req.JobUrl, extID: req.ExternalJobId,
			status: st, round: req.InterviewRound, itype: req.InterviewType, appDate: tsPtr(req.ApplicationDate), eventTime: eventTime, srcAcc: srcAcc,
			accEmail: req.SourceAccountEmail, ev: ev, confidence: req.Confidence, actor: actor, idemKey: req.IdempotencyKey,
			recruiterName: req.RecruiterName, recruiterEmail: req.RecruiterEmail, summary: "Application tracked"})
		if err != nil {
			return err
		}
		out = result("created", a)
		return idemSave(ctx, tx, user, req.IdempotencyKey, opCreate, out)
	})
	return out, err
}

// ---------------- UpdateApplicationStatus ----------------

type statusChange struct {
	user, appID     uuid.UUID
	newStatus       string
	round           int32
	itype           string
	eventTime       time.Time
	scheduledFor    *time.Time
	deadline        *time.Time
	summary         string
	ev              evidence
	confidence      float64
	actor           string
	expectedVersion *int64
	idemKey         string
	eventType       string
}

type statusOutcome struct {
	outcome string // applied | recorded | conflict
	app     *App
	eventID uuid.UUID
}

// applyStatusTx implements the status rules inside the caller's transaction (row-locked):
//
//	(a) expected_version set and different           -> conflict, nothing written
//	(b) event older than the one that set the status -> history only (status_applied=false)
//	(c) status was corrected manually                -> history only
//	(d) APPLIED over any other status                -> history only (a confirmation is by nature the first stage)
//	(e) otherwise                                    -> status/round/type/next action updated, version+1, history appended.
func applyStatusTx(ctx context.Context, tx pgx.Tx, c statusChange) (*statusOutcome, error) {
	a, err := loadApp(ctx, tx, c.user, c.appID, true)
	if err != nil {
		return nil, err
	}
	if c.expectedVersion != nil && *c.expectedVersion != a.Version {
		return &statusOutcome{outcome: "conflict", app: a}, nil
	}
	stale := a.StatusEventAt != nil && c.eventTime.Before(*a.StatusEventAt)
	recordOnly := stale || a.manual("status") || (c.newStatus == StApplied && a.Status != StApplied)
	if c.eventType == "" {
		c.eventType = "status_changed"
	}
	eid, err := insertEvent(ctx, tx, eventIn{userID: c.user, appID: c.appID, eventType: c.eventType, statusFrom: a.Status, statusTo: c.newStatus,
		statusApplied: !recordOnly, interviewType: c.itype, round: c.round, occurredAt: c.eventTime, summary: c.summary, scheduledFor: c.scheduledFor,
		deadline: c.deadline, ev: c.ev, confidence: c.confidence, actor: c.actor, idemKey: c.idemKey})
	if err != nil {
		return nil, err
	}
	var set []string
	var args []any
	arg := func(col string, v any) {
		args = append(args, v)
		set = append(set, fmt.Sprintf("%s=$%d", col, len(args)+2))
	}
	newer := a.LastActivityAt == nil || c.eventTime.After(*a.LastActivityAt)
	if !recordOnly {
		arg("status", c.newStatus)
		arg("status_event_at", c.eventTime)
		if !a.manual("interview_round") {
			switch {
			case c.round > 0:
				arg("interview_round", c.round)
			case IsInterview(c.newStatus) && a.Status != c.newStatus:
				set = append(set, "interview_round=NULL") // a new interview stage: round not known yet
			}
		}
		if !a.manual("interview_type") {
			switch {
			case strings.TrimSpace(c.itype) != "":
				arg("interview_type", trunc(c.itype, 100))
			case IsInterview(c.newStatus) && a.Status != c.newStatus:
				set = append(set, "interview_type=NULL")
			}
		}
		if !a.manual("next_action_at") {
			if IsClosed(c.newStatus) {
				set = append(set, "next_action_at=NULL")
			} else if t := firstTime(c.scheduledFor, c.deadline); t != nil {
				arg("next_action_at", *t)
			}
		}
	}
	if newer {
		arg("last_activity_at", c.eventTime)
	}
	app := a
	if len(set) > 0 {
		v, err := bump(ctx, tx, c.user, c.appID, strings.Join(set, ", "), args...)
		if err != nil {
			return nil, err
		}
		_ = v
		if app, err = loadApp(ctx, tx, c.user, c.appID, false); err != nil {
			return nil, err
		}
	}
	change := "event_recorded"
	if !recordOnly {
		change = "status_changed"
	}
	if err := emit(ctx, tx, c.user, a.OrchestratorInstanceID, &eventsv1.ApplicationChanged{ApplicationId: a.ID.String(), Change: change, Company: app.Company, Status: app.Status, Version: app.Version}); err != nil {
		return nil, err
	}
	out := "applied"
	if recordOnly {
		out = "recorded"
	}
	return &statusOutcome{outcome: out, app: app, eventID: eid}, nil
}

func firstTime(ts ...*time.Time) *time.Time {
	for _, t := range ts {
		if t != nil {
			return t
		}
	}
	return nil
}

func (s *Store) UpdateStatus(ctx context.Context, req *pb.UpdateApplicationStatusRequest) (*pb.MutationResult, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	appID, err := parseUUID("application_id", req.ApplicationId)
	if err != nil {
		return nil, err
	}
	st := normStatus(req.NewStatus)
	if !ValidStatus(st) {
		return nil, errInvalid("new_status %q is not a supported status", req.NewStatus)
	}
	if req.InterviewRound < 0 {
		return nil, errInvalid("interview_round must be positive")
	}
	if err := validConfidence(req.Confidence); err != nil {
		return nil, err
	}
	actor, err := validActor(req.Actor, "ai")
	if err != nil {
		return nil, err
	}
	var out *pb.MutationResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if prev, err := idemBegin(ctx, tx, user, req.IdempotencyKey, opStatus); err != nil || prev != nil {
			out = prev
			return err
		}
		o, err := applyStatusTx(ctx, tx, statusChange{user: user, appID: appID, newStatus: st, round: req.InterviewRound, itype: req.InterviewType,
			eventTime: eventTimeOr(tsPtr(req.EventTime)), scheduledFor: tsPtr(req.ScheduledFor), deadline: tsPtr(req.Deadline), summary: req.Summary,
			ev: evFromProto(req.Evidence, "email"), confidence: req.Confidence, actor: actor, expectedVersion: req.ExpectedVersion, idemKey: req.IdempotencyKey})
		if err != nil {
			return err
		}
		out = result(o.outcome, o.app)
		if o.eventID != uuid.Nil {
			out.EventId = o.eventID.String()
		}
		if o.outcome == "conflict" {
			out.Message = "expected_version does not match; re-read the application and retry"
			return nil // conflicts are not stored: a retry with a fresh version is a different request
		}
		return idemSave(ctx, tx, user, req.IdempotencyKey, opStatus, out)
	})
	return out, err
}

// ---------------- RecordApplicationEvent ----------------

func (s *Store) RecordEvent(ctx context.Context, req *pb.RecordApplicationEventRequest) (*pb.MutationResult, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	appID, err := parseUUID("application_id", req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if !kindRe.MatchString(req.EventType) {
		return nil, errInvalid("event_type must be lower_snake_case (max 64 chars)")
	}
	if req.InterviewRound < 0 {
		return nil, errInvalid("interview_round must be positive")
	}
	if err := validConfidence(req.Confidence); err != nil {
		return nil, err
	}
	actor, err := validActor(req.Actor, "ai")
	if err != nil {
		return nil, err
	}
	eventTime := eventTimeOr(tsPtr(req.EventTime))
	var out *pb.MutationResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if prev, err := idemBegin(ctx, tx, user, req.IdempotencyKey, opEvent); err != nil || prev != nil {
			out = prev
			return err
		}
		a, err := loadApp(ctx, tx, user, appID, true)
		if err != nil {
			return err
		}
		sched, dl := tsPtr(req.ScheduledFor), tsPtr(req.Deadline)
		eid, err := insertEvent(ctx, tx, eventIn{userID: user, appID: appID, eventType: req.EventType, occurredAt: eventTime, summary: req.Summary,
			scheduledFor: sched, deadline: dl, interviewType: req.InterviewType, round: req.InterviewRound, ev: evFromProto(req.Evidence, "email"),
			confidence: req.Confidence, actor: actor, idemKey: req.IdempotencyKey})
		if err != nil {
			return err
		}
		if err := upsertContact(ctx, tx, user, appID, req.RecruiterName, req.RecruiterEmail); err != nil {
			return err
		}
		var set []string
		var args []any
		newest := a.LastActivityAt == nil || !eventTime.Before(*a.LastActivityAt)
		if newest {
			args = append(args, eventTime)
			set = append(set, "last_activity_at=$3")
			if t := firstTime(sched, dl); t != nil && !a.manual("next_action_at") && !IsClosed(a.Status) {
				args = append(args, *t)
				set = append(set, "next_action_at=$4")
			}
		}
		app := a
		if len(set) > 0 {
			if _, err := bump(ctx, tx, user, appID, strings.Join(set, ", "), args...); err != nil {
				return err
			}
			if app, err = loadApp(ctx, tx, user, appID, false); err != nil {
				return err
			}
		}
		if err := emit(ctx, tx, user, a.OrchestratorInstanceID, &eventsv1.ApplicationChanged{ApplicationId: appID.String(), Change: "event_recorded", Company: app.Company, Status: app.Status, Version: app.Version}); err != nil {
			return err
		}
		out = result("recorded", app)
		out.EventId = eid.String()
		return idemSave(ctx, tx, user, req.IdempotencyKey, opEvent, out)
	})
	return out, err
}

// ---------------- CreateApplicationTask ----------------

func (s *Store) CreateTask(ctx context.Context, req *pb.CreateApplicationTaskRequest) (*pb.MutationResult, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	appID, err := parseUUID("application_id", req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if !kindRe.MatchString(req.Kind) {
		return nil, errInvalid("kind must be lower_snake_case (max 64 chars)")
	}
	title := trunc(req.Title, 200)
	if title == "" {
		return nil, errInvalid("title is required")
	}
	due := tsPtr(req.DueAt)
	dueKind := req.DueKind
	switch dueKind {
	case "", "none":
		dueKind = "none"
		if due != nil {
			dueKind = "suggested" // a date that the email did not explicitly state as a deadline
		}
	case "explicit", "suggested":
		if due == nil {
			return nil, errInvalid("due_at is required when due_kind is %s", dueKind)
		}
	default:
		return nil, errInvalid("due_kind must be explicit, suggested or none")
	}
	ev := evFromProto(req.Evidence, "email")
	var out *pb.MutationResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if prev, err := idemBegin(ctx, tx, user, req.IdempotencyKey, opTask); err != nil || prev != nil {
			out = prev
			return err
		}
		a, err := loadApp(ctx, tx, user, appID, true)
		if err != nil {
			return err
		}
		dedupe := fmt.Sprintf("%s:%s:%s", appID, req.Kind, trunc(NormRole(title), 80))
		var id uuid.UUID
		var inserted bool
		err = tx.QueryRow(ctx, `INSERT INTO application_tasks(id,user_id,application_id,kind,title,due_at,due_kind,dedupe_key,source_account_id,source_message_id)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
			ON CONFLICT (user_id, dedupe_key) DO UPDATE SET due_at=EXCLUDED.due_at, due_kind=EXCLUDED.due_kind, updated_at=now()
			  WHERE application_tasks.status='open' AND NOT application_tasks.user_edited AND EXCLUDED.due_kind='explicit'
			RETURNING id, (xmax = 0)`,
			uuid.New(), user, appID, req.Kind, title, due, dueKind, dedupe, ev.accountID, nilIfEmpty(ev.messageID)).Scan(&id, &inserted)
		outcome := "created"
		if errors.Is(err, pgx.ErrNoRows) { // an identical task exists and nothing needed to change
			outcome = "noop"
			if err := tx.QueryRow(ctx, `SELECT id FROM application_tasks WHERE user_id=$1 AND dedupe_key=$2`, user, dedupe).Scan(&id); err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else if !inserted {
			outcome = "applied"
		}
		app := a
		if outcome != "noop" {
			if app, err = refreshNextAction(ctx, tx, a); err != nil {
				return err
			}
			change := "created"
			if outcome == "applied" {
				change = "updated"
			}
			if err := emit(ctx, tx, user, a.OrchestratorInstanceID, &eventsv1.ApplicationTaskChanged{ApplicationId: appID.String(), TaskId: id.String(), Change: change}); err != nil {
				return err
			}
		}
		out = result(outcome, app)
		out.TaskId = id.String()
		return idemSave(ctx, tx, user, req.IdempotencyKey, opTask, out)
	})
	return out, err
}

// refreshNextAction points next_action_at at the earliest open explicit task that is not long past, unless the
// user corrected next_action_at manually. It never clears a value (status-derived dates stay).
func refreshNextAction(ctx context.Context, tx pgx.Tx, a *App) (*App, error) {
	if a.manual("next_action_at") || IsClosed(a.Status) {
		return a, nil
	}
	var next *time.Time
	if err := tx.QueryRow(ctx, `SELECT min(due_at) FROM application_tasks WHERE user_id=$1 AND application_id=$2 AND status='open'
		AND due_kind='explicit' AND due_at >= now() - interval '1 day'`, a.UserID, a.ID).Scan(&next); err != nil {
		return nil, err
	}
	if next == nil || (a.NextActionAt != nil && a.NextActionAt.Equal(*next)) {
		return a, nil
	}
	if _, err := bump(ctx, tx, a.UserID, a.ID, "next_action_at=$3", *next); err != nil {
		return nil, err
	}
	return loadApp(ctx, tx, a.UserID, a.ID, false)
}

// ---------------- RequestManualReview ----------------

func (s *Store) RequestReview(ctx context.Context, req *pb.RequestManualReviewRequest) (*pb.MutationResult, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	inst, err := parseUUID("orchestrator_instance_id", req.OrchestratorInstanceId)
	if err != nil {
		return nil, err
	}
	switch req.Kind {
	case "ambiguous_match", "low_confidence", "conflicting_information":
	default:
		return nil, errInvalid("kind must be ambiguous_match, low_confidence or conflicting_information")
	}
	if len(req.CandidateIds) > 10 {
		return nil, errInvalid("at most 10 candidate_ids")
	}
	cids := make([]uuid.UUID, 0, len(req.CandidateIds))
	for _, c := range req.CandidateIds {
		id, err := parseUUID("candidate_ids", c)
		if err != nil {
			return nil, err
		}
		cids = append(cids, id)
	}
	if ps := normStatus(req.ProposedStatus); ps != "" && !ValidStatus(ps) {
		return nil, errInvalid("proposed_status %q is not a supported status", req.ProposedStatus)
	}
	ev := evFromProto(req.Evidence, "email")
	var out *pb.MutationResult
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if prev, err := idemBegin(ctx, tx, user, req.IdempotencyKey, opReview); err != nil || prev != nil {
			out = prev
			return err
		}
		if len(cids) > 0 { // candidates must be this user's applications (never trust ids from outside)
			var n int
			if err := tx.QueryRow(ctx, `SELECT count(*) FROM job_applications WHERE user_id=$1 AND id = ANY($2)`, user, cids).Scan(&n); err != nil {
				return err
			}
			if n != len(uniqueIDs(cids)) {
				return errInvalid("candidate_ids must be existing applications of the user")
			}
		}
		id := uuid.New()
		if _, err := tx.Exec(ctx, `INSERT INTO review_items(id,user_id,orchestrator_instance_id,kind,reason,candidate_ids,proposed_company,proposed_role,proposed_status,
			source_account_id,source_message_id,source_thread_id,source_subject,source_received_at,evidence_excerpt,idempotency_key)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)`,
			id, user, inst, req.Kind, trunc(req.Reason, 500), uniqueIDs(cids), nilIfEmpty(trunc(req.ProposedCompany, 200)), nilIfEmpty(trunc(req.ProposedRole, 200)),
			nilIfEmpty(normStatus(req.ProposedStatus)), ev.accountID, nilIfEmpty(ev.messageID), nilIfEmpty(ev.threadID), nilIfEmpty(ev.subject), ev.receivedAt,
			nilIfEmpty(ev.excerpt), req.IdempotencyKey); err != nil {
			return err
		}
		if err := emit(ctx, tx, user, inst, &eventsv1.ReviewQueueChanged{ReviewItemId: id.String(), Change: "created"}); err != nil {
			return err
		}
		out = &pb.MutationResult{Outcome: "review_created", ReviewItemId: id.String()}
		return idemSave(ctx, tx, user, req.IdempotencyKey, opReview, out)
	})
	return out, err
}

func uniqueIDs(in []uuid.UUID) []uuid.UUID {
	seen := map[uuid.UUID]bool{}
	out := make([]uuid.UUID, 0, len(in))
	for _, id := range in {
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

type createParams struct {
	user, inst                  uuid.UUID
	company, role               string
	jobURL, extID               string
	status                      string
	round                       int32
	itype                       string
	appDate                     *time.Time
	eventTime                   time.Time
	srcAcc                      *uuid.UUID
	accEmail                    string
	ev                          evidence
	confidence                  float64
	actor, idemKey, summary     string
	recruiterName, recruiterEmail string
}

// createAppTx inserts an application with its first history event (and recruiter contact) and emits ApplicationChanged.
// Role/URL/ids are stored only when provided: nothing is invented.
func createAppTx(ctx context.Context, tx pgx.Tx, p createParams) (*App, error) {
	id := uuid.New()
	role := nilIfEmpty(trunc(p.role, 200))
	var roleNorm *string
	if role != nil {
		if n := NormRole(*role); n != "" {
			roleNorm = &n
		}
	}
	var round *int32
	if p.round > 0 {
		round = &p.round
	}
	if _, err := tx.Exec(ctx, `INSERT INTO job_applications(id,user_id,orchestrator_instance_id,company,company_norm,role,role_norm,job_url,external_job_id,
		status,status_event_at,interview_round,interview_type,application_date,last_activity_at,source_account_id,source_account_email)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)`,
		id, p.user, p.inst, p.company, NormCompany(p.company), role, roleNorm, nilIfEmpty(trunc(p.jobURL, 2000)), nilIfEmpty(trunc(p.extID, 200)),
		p.status, p.eventTime, round, nilIfEmpty(trunc(p.itype, 100)), p.appDate, p.eventTime, p.srcAcc, nilIfEmpty(trunc(p.accEmail, 320))); err != nil {
		return nil, err
	}
	evType := "application_created"
	if p.status == StApplied {
		evType = "applied"
	}
	if _, err := insertEvent(ctx, tx, eventIn{userID: p.user, appID: id, eventType: evType, statusTo: p.status, statusApplied: true, interviewType: p.itype,
		round: p.round, occurredAt: p.eventTime, summary: p.summary, ev: p.ev, confidence: p.confidence, actor: p.actor, idemKey: p.idemKey}); err != nil {
		return nil, err
	}
	if err := upsertContact(ctx, tx, p.user, id, p.recruiterName, p.recruiterEmail); err != nil {
		return nil, err
	}
	a, err := loadApp(ctx, tx, p.user, id, false)
	if err != nil {
		return nil, err
	}
	if err := emit(ctx, tx, p.user, p.inst, &eventsv1.ApplicationChanged{ApplicationId: id.String(), Change: "created", Company: a.Company, Status: a.Status, Version: a.Version}); err != nil {
		return nil, err
	}
	return a, nil
}
