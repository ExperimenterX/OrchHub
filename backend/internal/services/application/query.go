package application

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	pb "orchhub/internal/gen/applicationv1"
	"orchhub/internal/platform/pg"
)

// Filter is the parsed form of pb.Filter.
type Filter struct {
	Search          string // company, role, recruiter
	Company         string
	Role            string
	Recruiter       string
	Statuses        []string
	ExcludeStatuses []string
	HideClosed      bool // REJECTED / WITHDRAWN / ACCEPTED are hidden, never deleted
	AppliedFrom     *time.Time
	AppliedTo       *time.Time
	ActivityFrom    *time.Time
	ActivityTo      *time.Time
	NextActionFrom  *time.Time
	NextActionTo    *time.Time
	UpcomingDays    *int // next action within the next N days
	AccountIDs      []uuid.UUID
	ActionRequired  *bool
	InstanceID      *uuid.UUID
}

type Sort struct {
	Field string // company | application_date | last_activity | status | next_action (alias: deadline)
	Desc  bool
}

type Page struct{ Page, PageSize int }

var sortCols = map[string]string{
	"company":          "a.company_norm",
	"role":             "a.role_norm",
	"application_date": "a.application_date",
	"last_activity":    "a.last_activity_at",
	"status":           statusRankExpr,
	"next_action":      "a.next_action_at",
	"deadline":         "a.next_action_at",
}

type qb struct {
	where []string
	args  []any
}

func (q *qb) add(cond string, v ...any) {
	for _, a := range v {
		q.args = append(q.args, a)
		cond = strings.Replace(cond, "?", fmt.Sprintf("$%d", len(q.args)), 1)
	}
	q.where = append(q.where, cond)
}

func escLike(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(strings.TrimSpace(s)) + "%"
}

func buildWhere(userID uuid.UUID, f Filter) *qb {
	q := &qb{}
	q.add("a.user_id = ?", userID) // user-level isolation is always the first predicate
	if f.InstanceID != nil {
		q.add("a.orchestrator_instance_id = ?", *f.InstanceID)
	}
	if f.Search != "" {
		l := escLike(f.Search)
		q.add(`(a.company ILIKE ? OR a.role ILIKE ? OR EXISTS (SELECT 1 FROM application_contacts c WHERE c.user_id=a.user_id AND c.application_id=a.id AND (c.name ILIKE ? OR c.email ILIKE ?)))`, l, l, l, l)
	}
	if f.Company != "" {
		q.add("a.company ILIKE ?", escLike(f.Company))
	}
	if f.Role != "" {
		q.add("a.role ILIKE ?", escLike(f.Role))
	}
	if f.Recruiter != "" {
		l := escLike(f.Recruiter)
		q.add(`EXISTS (SELECT 1 FROM application_contacts c WHERE c.user_id=a.user_id AND c.application_id=a.id AND (c.name ILIKE ? OR c.email ILIKE ?))`, l, l)
	}
	if len(f.Statuses) > 0 {
		q.add("a.status = ANY(?)", f.Statuses)
	}
	if len(f.ExcludeStatuses) > 0 {
		q.add("NOT (a.status = ANY(?))", f.ExcludeStatuses)
	}
	if f.HideClosed {
		q.add("a.status NOT IN ('REJECTED','WITHDRAWN','ACCEPTED')")
	}
	rng := func(col string, from, to *time.Time) {
		if from != nil {
			q.add(col+" >= ?", *from)
		}
		if to != nil {
			q.add(col+" <= ?", *to)
		}
	}
	rng("a.application_date", f.AppliedFrom, f.AppliedTo)
	rng("a.last_activity_at", f.ActivityFrom, f.ActivityTo)
	rng("a.next_action_at", f.NextActionFrom, f.NextActionTo)
	if f.UpcomingDays != nil {
		q.add("a.next_action_at BETWEEN now() AND now() + (? * interval '1 day')", *f.UpcomingDays)
	}
	if len(f.AccountIDs) > 0 {
		q.add("a.source_account_id = ANY(?)", f.AccountIDs)
	}
	if f.ActionRequired != nil {
		if *f.ActionRequired {
			q.add(actionExpr)
		} else {
			q.add("NOT " + actionExpr)
		}
	}
	return q
}

// FilterFromProto validates and converts the wire filter.
func FilterFromProto(p *pb.Filter) (Filter, error) {
	var f Filter
	if p == nil {
		return f, nil
	}
	f = Filter{Search: p.Search, Company: p.Company, Role: p.Role, Recruiter: p.Recruiter, HideClosed: p.HideClosed,
		AppliedFrom: tsPtr(p.AppliedFrom), AppliedTo: tsPtr(p.AppliedTo), ActivityFrom: tsPtr(p.LastActivityFrom), ActivityTo: tsPtr(p.LastActivityTo),
		NextActionFrom: tsPtr(p.NextActionFrom), NextActionTo: tsPtr(p.NextActionTo), ActionRequired: p.ActionRequired}
	for _, s := range p.Statuses {
		s = normStatus(s)
		if !ValidStatus(s) {
			return f, errInvalid("unknown status %q", s)
		}
		f.Statuses = append(f.Statuses, s)
	}
	for _, s := range p.ExcludeStatuses {
		s = normStatus(s)
		if !ValidStatus(s) {
			return f, errInvalid("unknown status %q", s)
		}
		f.ExcludeStatuses = append(f.ExcludeStatuses, s)
	}
	if p.UpcomingDeadlineDays > 0 {
		d := int(p.UpcomingDeadlineDays)
		f.UpcomingDays = &d
	}
	for _, a := range p.AccountIds {
		id, err := parseUUID("account_ids", a)
		if err != nil {
			return f, err
		}
		f.AccountIDs = append(f.AccountIDs, id)
	}
	if p.OrchestratorInstanceId != "" {
		id, err := parseUUID("orchestrator_instance_id", p.OrchestratorInstanceId)
		if err != nil {
			return f, err
		}
		f.InstanceID = &id
	}
	return f, nil
}

type ListResult struct {
	Rows     []*App
	Total    int
	Page     int
	PageSize int
}

// List is server-side filtered/sorted/paginated. The sort always ends with a.id for deterministic paging.
func (s *Store) List(ctx context.Context, userID uuid.UUID, f Filter, so Sort, p Page) (*ListResult, error) {
	if p.Page < 1 {
		p.Page = 1
	}
	maxPS := s.MaxPageSize
	if maxPS <= 0 {
		maxPS = 200
	}
	if p.PageSize < 1 {
		p.PageSize = 25
	}
	if p.PageSize > maxPS {
		p.PageSize = maxPS
	}
	col, ok := sortCols[so.Field]
	if !ok {
		col, so.Desc = sortCols["last_activity"], true
	}
	dir := "ASC"
	if so.Desc {
		dir = "DESC"
	}
	q := buildWhere(userID, f)
	where := strings.Join(q.where, " AND ")
	var total int
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM job_applications a WHERE `+where, q.args...).Scan(&total); err != nil {
		return nil, err
	}
	args := append(append([]any{}, q.args...), p.PageSize, (p.Page-1)*p.PageSize)
	rows, err := s.Pool.Query(ctx, fmt.Sprintf(`SELECT %s FROM job_applications a WHERE %s ORDER BY %s %s NULLS LAST, a.id ASC LIMIT $%d OFFSET $%d`,
		appSelect, where, col, dir, len(q.args)+1, len(q.args)+2), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	res := &ListResult{Total: total, Page: p.Page, PageSize: p.PageSize}
	for rows.Next() {
		a, err := scanApp(rows)
		if err != nil {
			return nil, err
		}
		res.Rows = append(res.Rows, a)
	}
	return res, rows.Err()
}

// Detail loads one application with bounded events, its tasks, contacts and thread ids.
func (s *Store) Detail(ctx context.Context, q pg.DBTX, user, id uuid.UUID, eventLimit int) (*pb.ApplicationDetail, error) {
	a, err := loadApp(ctx, q, user, id, false)
	if err != nil {
		return nil, err
	}
	if eventLimit < 1 {
		eventLimit = 50
	}
	if eventLimit > 200 {
		eventLimit = 200
	}
	d := &pb.ApplicationDetail{Summary: a.proto(), Notes: sv(a.Notes), ManualFields: a.ManualFields}
	if d.ManualFields == nil {
		d.ManualFields = []string{}
	}
	if d.Events, err = listEvents(ctx, q, user, id, eventLimit, 0); err != nil {
		return nil, err
	}
	if d.Tasks, err = listTasks(ctx, q, user, &id, "", nil, 200); err != nil {
		return nil, err
	}
	rows, err := q.Query(ctx, `SELECT id, name, email, COALESCE(role,'') FROM application_contacts WHERE user_id=$1 AND application_id=$2 ORDER BY created_at, id LIMIT 50`, user, id)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var c pb.Contact
		var cid uuid.UUID
		if err := rows.Scan(&cid, &c.Name, &c.Email, &c.Role); err != nil {
			rows.Close()
			return nil, err
		}
		c.Id = cid.String()
		d.Contacts = append(d.Contacts, &c)
	}
	rows.Close()
	trows, err := q.Query(ctx, `SELECT DISTINCT source_thread_id FROM application_events WHERE user_id=$1 AND application_id=$2 AND source_thread_id IS NOT NULL LIMIT 50`, user, id)
	if err != nil {
		return nil, err
	}
	defer trows.Close()
	for trows.Next() {
		var t string
		if err := trows.Scan(&t); err != nil {
			return nil, err
		}
		d.ThreadIds = append(d.ThreadIds, t)
	}
	return d, trows.Err()
}

func listEvents(ctx context.Context, q pg.DBTX, user, appID uuid.UUID, limit, offset int) ([]*pb.ApplicationEvent, error) {
	if limit < 1 || limit > 200 {
		limit = 50
	}
	if offset < 0 {
		offset = 0
	}
	rows, err := q.Query(ctx, `SELECT e.id, e.event_type, COALESCE(e.status_from,''), COALESCE(e.status_to,''), COALESCE(e.interview_type,''), COALESCE(e.interview_round,0),
		e.occurred_at, e.summary, e.scheduled_for, e.deadline, e.source_type, e.source_account_id, COALESCE(e.source_message_id,''), COALESCE(e.source_thread_id,''),
		COALESCE(e.source_subject,''), e.source_received_at, COALESCE(e.evidence_excerpt,''), e.confidence, e.actor, e.status_applied
		FROM application_events e WHERE e.user_id=$1 AND e.application_id=$2 ORDER BY e.occurred_at DESC, e.created_at DESC, e.id LIMIT $3 OFFSET $4`, user, appID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*pb.ApplicationEvent
	for rows.Next() {
		var e pb.ApplicationEvent
		var id uuid.UUID
		var occurred time.Time
		var sched, dl, recv *time.Time
		var acc *uuid.UUID
		var src pb.Evidence
		var conf float32
		if err := rows.Scan(&id, &e.EventType, &e.StatusFrom, &e.StatusTo, &e.InterviewType, &e.InterviewRound, &occurred, &e.Summary, &sched, &dl,
			&src.SourceType, &acc, &src.MessageId, &src.ThreadId, &src.Subject, &recv, &src.Excerpt, &conf, &e.Actor, &e.StatusApplied); err != nil {
			return nil, err
		}
		e.Id, e.OccurredAt, e.ScheduledFor, e.Deadline, e.Confidence = id.String(), ts(&occurred), ts(sched), ts(dl), float64(conf)
		src.ReceivedAt = ts(recv)
		if acc != nil {
			src.AccountId = acc.String()
		}
		e.Source = &src
		out = append(out, &e)
	}
	return out, rows.Err()
}

func listTasks(ctx context.Context, q pg.DBTX, user uuid.UUID, appID *uuid.UUID, status string, inst *uuid.UUID, limit int) ([]*pb.Task, error) {
	if limit < 1 || limit > 500 {
		limit = 100
	}
	sql := `SELECT t.id, t.application_id, a.company, COALESCE(a.role,''), t.kind, t.title, t.due_at, t.due_kind, t.status
		FROM application_tasks t JOIN job_applications a ON a.id=t.application_id AND a.user_id=t.user_id WHERE t.user_id=$1`
	args := []any{user}
	if appID != nil {
		args = append(args, *appID)
		sql += fmt.Sprintf(" AND t.application_id=$%d", len(args))
	}
	if status != "" {
		args = append(args, status)
		sql += fmt.Sprintf(" AND t.status=$%d", len(args))
	}
	if inst != nil {
		args = append(args, *inst)
		sql += fmt.Sprintf(" AND a.orchestrator_instance_id=$%d", len(args))
	}
	args = append(args, limit)
	sql += fmt.Sprintf(" ORDER BY t.due_at NULLS LAST, t.created_at, t.id LIMIT $%d", len(args))
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*pb.Task
	for rows.Next() {
		var t pb.Task
		var id, app uuid.UUID
		var due *time.Time
		if err := rows.Scan(&id, &app, &t.Company, &t.Role, &t.Kind, &t.Title, &due, &t.DueKind, &t.Status); err != nil {
			return nil, err
		}
		t.Id, t.ApplicationId, t.DueAt = id.String(), app.String(), ts(due)
		out = append(out, &t)
	}
	return out, rows.Err()
}

// Summarize computes aggregates from persisted rows (nothing hardcoded).
func (s *Store) Summarize(ctx context.Context, user uuid.UUID, inst *uuid.UUID) (*pb.Summary, error) {
	f := Filter{InstanceID: inst}
	q := buildWhere(user, f)
	out := &pb.Summary{ByStatus: map[string]int32{}}
	err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*),
		count(*) FILTER (WHERE %s),
		count(*) FILTER (WHERE a.status='ASSESSMENT' AND (a.next_action_at IS NULL OR a.next_action_at >= now())),
		count(*) FILTER (WHERE a.status IN ('INTERVIEW','FINAL_INTERVIEW') AND (a.next_action_at IS NULL OR a.next_action_at >= now())),
		count(*) FILTER (WHERE a.last_activity_at >= now() - interval '7 days')
		FROM job_applications a WHERE %s`, actionExpr, strings.Join(q.where, " AND ")), q.args...).
		Scan(&out.Total, &out.ActionRequired, &out.UpcomingAssessments, &out.UpcomingInterviews, &out.RecentlyUpdated)
	if err != nil {
		return nil, err
	}
	rows, err := s.Pool.Query(ctx, `SELECT status, count(*) FROM job_applications a WHERE `+strings.Join(q.where, " AND ")+` GROUP BY status`, q.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st string
		var n int32
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		out.ByStatus[st] = n
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rsql, rargs := `SELECT count(*) FROM review_items WHERE user_id=$1 AND status='open'`, []any{user}
	if inst != nil {
		rsql += ` AND orchestrator_instance_id=$2`
		rargs = append(rargs, *inst)
	}
	if err := s.Pool.QueryRow(ctx, rsql, rargs...).Scan(&out.OpenReviews); err != nil {
		return nil, err
	}
	return out, nil
}

// Reviews lists the user's open review items with candidate applications.
func (s *Store) Reviews(ctx context.Context, user uuid.UUID, inst *uuid.UUID) ([]*pb.ReviewItem, error) {
	sql := `SELECT id, kind, reason, status, created_at, COALESCE(orchestrator_instance_id::text,''), candidate_ids, COALESCE(proposed_company,''), COALESCE(proposed_role,''),
		COALESCE(proposed_status,''), source_account_id, COALESCE(source_message_id,''), COALESCE(source_thread_id,''), COALESCE(source_subject,''), source_received_at,
		COALESCE(evidence_excerpt,'') FROM review_items WHERE user_id=$1 AND status='open'`
	args := []any{user}
	if inst != nil {
		sql += ` AND orchestrator_instance_id=$2`
		args = append(args, *inst)
	}
	sql += ` ORDER BY created_at DESC, id LIMIT 200`
	rows, err := s.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	var items []*pb.ReviewItem
	var cands [][]uuid.UUID
	all := map[uuid.UUID]bool{}
	for rows.Next() {
		var it pb.ReviewItem
		var id uuid.UUID
		var created time.Time
		var cids []uuid.UUID
		var src pb.Evidence
		var acc *uuid.UUID
		var recv *time.Time
		if err := rows.Scan(&id, &it.Kind, &it.Reason, &it.Status, &created, &it.OrchestratorInstanceId, &cids, &it.ProposedCompany, &it.ProposedRole, &it.ProposedStatus,
			&acc, &src.MessageId, &src.ThreadId, &src.Subject, &recv, &src.Excerpt); err != nil {
			rows.Close()
			return nil, err
		}
		it.Id, it.CreatedAt = id.String(), ts(&created)
		src.SourceType, src.ReceivedAt = "email", ts(recv)
		if acc != nil {
			src.AccountId = acc.String()
		}
		it.Source = &src
		items = append(items, &it)
		cands = append(cands, cids)
		for _, c := range cids {
			all[c] = true
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, len(all))
	for id := range all {
		ids = append(ids, id)
	}
	apps, err := s.byIDs(ctx, user, ids, nil)
	if err != nil {
		return nil, err
	}
	for i, it := range items {
		for _, c := range cands[i] {
			if a, ok := apps[c]; ok {
				it.Candidates = append(it.Candidates, a.proto())
			}
		}
	}
	return items, nil
}

var _ = pgx.ErrNoRows
