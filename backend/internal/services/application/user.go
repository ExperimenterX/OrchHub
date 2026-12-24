package application

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "orchhub/internal/gen/applicationv1"
	eventsv1 "orchhub/internal/gen/eventsv1"
)

// manualNames are the fields a user correction protects from automation.
var manualNames = map[string]bool{
	"company": true, "role": true, "status": true, "interview_round": true, "interview_type": true, "job_url": true,
	"external_job_id": true, "notes": true, "next_action": true, "next_action_at": true, "application_date": true, "recruiter": true,
}

// Update applies a manual correction with optimistic concurrency. Corrected fields become "manual".
func (s *Store) Update(ctx context.Context, req *pb.UpdateApplicationRequest) (*pb.ApplicationDetail, error) {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return nil, err
	}
	appID, err := parseUUID("application_id", req.ApplicationId)
	if err != nil {
		return nil, err
	}
	if req.ExpectedVersion <= 0 {
		return nil, errInvalid("expected_version is required")
	}
	for _, r := range req.ReleaseManual {
		if !manualNames[r] {
			return nil, errInvalid("unknown manual field %q", r)
		}
	}
	var detail *pb.ApplicationDetail
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		a, err := loadApp(ctx, tx, user, appID, true)
		if err != nil {
			return err
		}
		if a.Version != req.ExpectedVersion {
			return status.Errorf(codes.Aborted, "version conflict: the application changed (current version %d)", a.Version)
		}
		var set []string
		var args []any
		arg := func(col string, v any) {
			args = append(args, v)
			set = append(set, fmt.Sprintf("%s=$%d", col, len(args)+2))
		}
		changed := map[string]bool{}
		mark := func(n string) { changed[n] = true }
		statusChanged := false
		newStatus := a.Status
		if req.Company != nil {
			c := trunc(*req.Company, 200)
			if c == "" || NormCompany(c) == "" {
				return errInvalid("company must not be empty")
			}
			arg("company", c)
			arg("company_norm", NormCompany(c))
			mark("company")
		}
		if req.Role != nil {
			r := trunc(*req.Role, 200)
			if r == "" {
				set = append(set, "role=NULL", "role_norm=NULL")
			} else {
				arg("role", r)
				if n := NormRole(r); n != "" {
					arg("role_norm", n)
				} else {
					set = append(set, "role_norm=NULL")
				}
			}
			mark("role")
		}
		if req.Status != nil {
			st := normStatus(*req.Status)
			if !ValidStatus(st) {
				return errInvalid("status %q is not a supported status", *req.Status)
			}
			if st != a.Status {
				statusChanged, newStatus = true, st
				arg("status", st)
				arg("status_event_at", now()) // a user correction is the newest word on the status
			}
			mark("status")
		}
		if req.InterviewRound != nil {
			if *req.InterviewRound < 0 {
				return errInvalid("interview_round must be positive")
			}
			if *req.InterviewRound == 0 {
				set = append(set, "interview_round=NULL")
			} else {
				arg("interview_round", *req.InterviewRound)
			}
			mark("interview_round")
		}
		text := func(p *string, col, name string, max int) {
			if p == nil {
				return
			}
			if v := trunc(*p, max); v == "" {
				set = append(set, col+"=NULL")
			} else {
				arg(col, v)
			}
			mark(name)
		}
		text(req.InterviewType, "interview_type", "interview_type", 100)
		text(req.JobUrl, "job_url", "job_url", 2000)
		text(req.ExternalJobId, "external_job_id", "external_job_id", 200)
		text(req.Notes, "notes", "notes", 5000)
		text(req.NextAction, "next_action", "next_action", 500)
		if t := tsPtr(req.ApplicationDate); t != nil {
			arg("application_date", *t)
			mark("application_date")
		} else if req.ClearApplicationDate {
			set = append(set, "application_date=NULL")
			mark("application_date")
		}
		if t := tsPtr(req.NextActionAt); t != nil {
			arg("next_action_at", *t)
			mark("next_action_at")
		} else if req.ClearNextActionAt {
			set = append(set, "next_action_at=NULL")
			mark("next_action_at")
		}
		if req.RecruiterName != nil || req.RecruiterEmail != nil {
			if err := setPrimaryContact(ctx, tx, user, appID, req.RecruiterName, req.RecruiterEmail); err != nil {
				return err
			}
			mark("recruiter")
		}
		// manual_fields = (current + corrected) - released
		manual := map[string]bool{}
		for _, m := range a.ManualFields {
			manual[m] = true
		}
		for n := range changed {
			manual[n] = true
		}
		for _, r := range req.ReleaseManual {
			delete(manual, r)
		}
		mf := make([]string, 0, len(manual))
		for n := range manual {
			mf = append(mf, n)
		}
		sortStrings(mf)
		if len(changed) == 0 && len(req.ReleaseManual) == 0 {
			detail, err = s.Detail(ctx, tx, user, appID, 50)
			return err
		}
		arg("manual_fields", mf)
		arg("last_activity_at", now())
		v, err := bump(ctx, tx, user, appID, strings.Join(set, ", "), args...)
		if err != nil {
			return err
		}
		if len(changed) > 0 {
			names := make([]string, 0, len(changed))
			for n := range changed {
				names = append(names, n)
			}
			sortStrings(names)
			ev := eventIn{userID: user, appID: appID, eventType: "correction", occurredAt: now(), summary: "Manually corrected: " + strings.Join(names, ", "),
				ev: evidence{sourceType: "user"}, confidence: 1, actor: "user"}
			if statusChanged {
				ev.statusFrom, ev.statusTo, ev.statusApplied = a.Status, newStatus, true
			}
			if _, err := insertEvent(ctx, tx, ev); err != nil {
				return err
			}
		}
		change := "updated"
		if statusChanged {
			change = "status_changed"
		}
		company := a.Company
		if req.Company != nil {
			company = trunc(*req.Company, 200)
		}
		if err := emit(ctx, tx, user, a.OrchestratorInstanceID, &eventsv1.ApplicationChanged{ApplicationId: appID.String(), Change: change, Company: company, Status: newStatus, Version: v}); err != nil {
			return err
		}
		detail, err = s.Detail(ctx, tx, user, appID, 50)
		return err
	})
	return detail, err
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
}

// setPrimaryContact updates the first contact (the "recruiter" shown in the table) or creates one.
func setPrimaryContact(ctx context.Context, tx pgx.Tx, user, app uuid.UUID, name, email *string) error {
	var id uuid.UUID
	var curName, curEmail string
	err := tx.QueryRow(ctx, `SELECT id, name, email FROM application_contacts WHERE user_id=$1 AND application_id=$2 ORDER BY created_at, id LIMIT 1 FOR UPDATE`, user, app).Scan(&id, &curName, &curEmail)
	if errors.Is(err, pgx.ErrNoRows) {
		n, e := "", ""
		if name != nil {
			n = *name
		}
		if email != nil {
			e = *email
		}
		return upsertContact(ctx, tx, user, app, n, e)
	}
	if err != nil {
		return err
	}
	if name != nil {
		curName = trunc(*name, 200)
	}
	if email != nil {
		curEmail = strings.ToLower(trunc(*email, 320))
	}
	_, err = tx.Exec(ctx, `UPDATE application_contacts SET name=$3, email=$4 WHERE id=$1 AND user_id=$2`, id, user, curName, curEmail)
	return err
}

func (s *Store) Delete(ctx context.Context, user, appID uuid.UUID) error {
	return s.inTx(ctx, func(tx pgx.Tx) error {
		var inst uuid.UUID
		var company, st string
		var ver int64
		err := tx.QueryRow(ctx, `DELETE FROM job_applications WHERE id=$1 AND user_id=$2 RETURNING orchestrator_instance_id, company, status, version`, appID, user).Scan(&inst, &company, &st, &ver)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound("application")
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE review_items SET candidate_ids = array_remove(candidate_ids, $2) WHERE user_id=$1 AND $2 = ANY(candidate_ids)`, user, appID); err != nil {
			return err
		}
		return emit(ctx, tx, user, inst, &eventsv1.ApplicationChanged{ApplicationId: appID.String(), Change: "deleted", Company: company, Status: st, Version: ver})
	})
}

func (s *Store) UpdateTask(ctx context.Context, req *pb.UpdateTaskRequest) error {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return err
	}
	taskID, err := parseUUID("task_id", req.TaskId)
	if err != nil {
		return err
	}
	if req.Status != nil {
		switch *req.Status {
		case "open", "done", "dismissed":
		default:
			return errInvalid("status must be open, done or dismissed")
		}
	}
	return s.inTx(ctx, func(tx pgx.Tx) error {
		var appID uuid.UUID
		err := tx.QueryRow(ctx, `SELECT application_id FROM application_tasks WHERE id=$1 AND user_id=$2 FOR UPDATE`, taskID, user).Scan(&appID)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound("task")
		}
		if err != nil {
			return err
		}
		var set []string
		var args []any
		arg := func(col string, v any) {
			args = append(args, v)
			set = append(set, fmt.Sprintf("%s=$%d", col, len(args)+2))
		}
		edited := false
		if req.Title != nil {
			t := trunc(*req.Title, 200)
			if t == "" {
				return errInvalid("title must not be empty")
			}
			arg("title", t)
			edited = true
		}
		if d := tsPtr(req.DueAt); d != nil {
			arg("due_at", *d)
			set = append(set, "due_kind='explicit'")
			edited = true
		} else if req.ClearDue {
			set = append(set, "due_at=NULL", "due_kind='none'")
			edited = true
		}
		if req.Status != nil {
			arg("status", *req.Status)
		}
		if len(set) == 0 {
			return nil
		}
		if edited {
			set = append(set, "user_edited=true")
		}
		if _, err := tx.Exec(ctx, `UPDATE application_tasks SET `+strings.Join(set, ", ")+`, updated_at=now() WHERE id=$1 AND user_id=$2`, append([]any{taskID, user}, args...)...); err != nil {
			return err
		}
		a, err := loadApp(ctx, tx, user, appID, true)
		if err != nil {
			return err
		}
		if _, err := refreshNextAction(ctx, tx, a); err != nil {
			return err
		}
		return emit(ctx, tx, user, a.OrchestratorInstanceID, &eventsv1.ApplicationTaskChanged{ApplicationId: appID.String(), TaskId: taskID.String(), Change: "updated"})
	})
}

// ResolveReview: link (apply the proposal to a chosen application, with the normal status rules), create, or dismiss.
func (s *Store) ResolveReview(ctx context.Context, req *pb.ResolveReviewRequest) error {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return err
	}
	rid, err := parseUUID("review_id", req.ReviewId)
	if err != nil {
		return err
	}
	switch req.Action {
	case "link", "create", "dismiss":
	default:
		return errInvalid("action must be link, create or dismiss")
	}
	var linkTo uuid.UUID
	if req.Action == "link" {
		if linkTo, err = parseUUID("application_id", req.ApplicationId); err != nil {
			return err
		}
	}
	return s.inTx(ctx, func(tx pgx.Tx) error {
		var inst *uuid.UUID
		var st, company, role, pStatus, msgID, threadID, subject, excerpt string
		var acc *uuid.UUID
		var recv *time.Time
		err := tx.QueryRow(ctx, `SELECT status, orchestrator_instance_id, COALESCE(proposed_company,''), COALESCE(proposed_role,''), COALESCE(proposed_status,''),
			source_account_id, COALESCE(source_message_id,''), COALESCE(source_thread_id,''), COALESCE(source_subject,''), source_received_at, COALESCE(evidence_excerpt,'')
			FROM review_items WHERE id=$1 AND user_id=$2 FOR UPDATE`, rid, user).Scan(&st, &inst, &company, &role, &pStatus, &acc, &msgID, &threadID, &subject, &recv, &excerpt)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound("review item")
		}
		if err != nil {
			return err
		}
		if st != "open" {
			return status.Errorf(codes.FailedPrecondition, "review item is already %s", st)
		}
		ev := evidence{sourceType: "email", accountID: acc, messageID: msgID, threadID: threadID, subject: subject, excerpt: excerpt, receivedAt: recv}
		eventTime := now()
		if recv != nil {
			eventTime = *recv
		}
		final := "resolved"
		switch req.Action {
		case "dismiss":
			final = "dismissed"
		case "link":
			a, err := loadApp(ctx, tx, user, linkTo, true)
			if err != nil {
				return err
			}
			if ValidStatus(pStatus) {
				if _, err := applyStatusTx(ctx, tx, statusChange{user: user, appID: linkTo, newStatus: pStatus, eventTime: eventTime, summary: "Linked from the review queue",
					ev: ev, confidence: 1, actor: "user", eventType: "review_linked"}); err != nil {
					return err
				}
			} else {
				if _, err := insertEvent(ctx, tx, eventIn{userID: user, appID: linkTo, eventType: "review_linked", occurredAt: eventTime, summary: "Email linked from the review queue",
					ev: ev, confidence: 1, actor: "user"}); err != nil {
					return err
				}
				if err := emit(ctx, tx, user, a.OrchestratorInstanceID, &eventsv1.ApplicationChanged{ApplicationId: linkTo.String(), Change: "event_recorded", Company: a.Company, Status: a.Status, Version: a.Version}); err != nil {
					return err
				}
			}
		case "create":
			if company == "" || inst == nil {
				return status.Errorf(codes.FailedPrecondition, "the review item has no proposed company to create an application from")
			}
			ps := pStatus
			if !ValidStatus(ps) {
				ps = StApplied
			}
			if _, err := createAppTx(ctx, tx, createParams{user: user, inst: *inst, company: company, role: role, status: ps, eventTime: eventTime, srcAcc: acc, ev: ev,
				confidence: 1, actor: "user", summary: "Created from the review queue"}); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE review_items SET status=$3, resolved_at=now() WHERE id=$1 AND user_id=$2`, rid, user, final); err != nil {
			return err
		}
		var instID uuid.UUID
		if inst != nil {
			instID = *inst
		}
		return emit(ctx, tx, user, instID, &eventsv1.ReviewQueueChanged{ReviewItemId: rid.String(), Change: "resolved"})
	})
}

// DeleteData removes the user's data: everything (accountID nil) or what originated from one account.
// For an account, applications sourced from it are deleted (ApplicationChanged deleted is emitted for each) and
// history/review/task rows referencing its messages are removed from applications that remain.
func DeleteData(ctx context.Context, tx pgx.Tx, user uuid.UUID, accountID *uuid.UUID) error {
	if accountID == nil {
		for _, t := range []string{"job_applications", "review_items", "idempotency_keys"} { // events/contacts/tasks cascade
			if _, err := tx.Exec(ctx, `DELETE FROM `+t+` WHERE user_id=$1`, user); err != nil {
				return err
			}
		}
		return nil
	}
	rows, err := tx.Query(ctx, `DELETE FROM job_applications WHERE user_id=$1 AND source_account_id=$2 RETURNING id, orchestrator_instance_id, company, status, version`, user, *accountID)
	if err != nil {
		return err
	}
	type del struct {
		id, inst uuid.UUID
		company  string
		status   string
		version  int64
	}
	var dels []del
	for rows.Next() {
		var d del
		if err := rows.Scan(&d.id, &d.inst, &d.company, &d.status, &d.version); err != nil {
			rows.Close()
			return err
		}
		dels = append(dels, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, q := range []string{
		`DELETE FROM application_events WHERE user_id=$1 AND source_account_id=$2`,
		`DELETE FROM application_tasks WHERE user_id=$1 AND source_account_id=$2`,
		`DELETE FROM review_items WHERE user_id=$1 AND source_account_id=$2`,
	} {
		if _, err := tx.Exec(ctx, q, user, *accountID); err != nil {
			return err
		}
	}
	for _, d := range dels {
		if err := emit(ctx, tx, user, d.inst, &eventsv1.ApplicationChanged{ApplicationId: d.id.String(), Change: "deleted", Company: d.company, Status: d.status, Version: d.version}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) DeleteUserData(ctx context.Context, req *pb.DeleteUserDataRequest) error {
	user, err := parseUUID("user_id", req.UserId)
	if err != nil {
		return err
	}
	var acc *uuid.UUID
	if req.AccountId != "" {
		id, err := parseUUID("account_id", req.AccountId)
		if err != nil {
			return err
		}
		acc = &id
	}
	return s.inTx(ctx, func(tx pgx.Tx) error { return DeleteData(ctx, tx, user, acc) })
}
