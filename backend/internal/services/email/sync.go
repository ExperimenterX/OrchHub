package email

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	eventsv1 "orchhub/internal/gen/eventsv1"
	"orchhub/internal/platform/events"
	"orchhub/internal/platform/kafkax"
	"orchhub/internal/platform/outbox"
	"orchhub/internal/platform/pg"
	"orchhub/internal/services/email/gmail"
)

const (
	maxProviderAttempts = 5
	lockTTL             = 5 * time.Minute
	recoveryWindow      = 30 * 24 * time.Hour // backfill window when an incremental cursor has expired
)

var errStopped = errors.New("sync run stopped (paused, cancelled or deleted)")

// run is one row of sync_runs.
type run struct {
	id, userID, accountID, instanceID uuid.UUID // id = execution id
	corr, kind, status                string
	historyID, pageToken, newHistory  *string // start cursor (from the checkpoint), resume token, pending cursor
	since                             *time.Time
	batchSize                         int
	listingDone, listingComplete      bool
	discovered, duplicates, enqueued  int
	providerErrors, attempts          int
}

const runCols = `execution_id, user_id, account_id, instance_id, correlation_id, kind, status, start_history_id, page_token, pending_history_id,
	since, batch_size, listing_done, listing_complete, discovered, duplicates, enqueued, provider_errors, attempts`

func scanRun(r pgx.Row) (*run, error) {
	var x run
	err := r.Scan(&x.id, &x.userID, &x.accountID, &x.instanceID, &x.corr, &x.kind, &x.status, &x.historyID, &x.pageToken, &x.newHistory,
		&x.since, &x.batchSize, &x.listingDone, &x.listingComplete, &x.discovered, &x.duplicates, &x.enqueued, &x.providerErrors, &x.attempts)
	return &x, err
}

// createRun registers a sync run for a SyncRequested event. A re-delivered request for a run that is
// paused resumes it from its checkpoint; any other re-delivery is a no-op.
//
// kinds: backfill (list since `since`), baseline (record the provider's current cursor, list nothing),
// incremental / manual (continue from the stored checkpoint; without one, a bounded backfill).
func createRun(ctx context.Context, tx pg.DBTX, userID uuid.UUID, e *eventsv1.SyncRequested, corrID string) error {
	eid, err1 := uuid.Parse(e.ExecutionId)
	aid, err2 := uuid.Parse(e.AccountId)
	iid, err3 := uuid.Parse(e.InstanceId)
	if err1 != nil || err2 != nil || err3 != nil {
		return kafkax.Permanent(errors.New("SyncRequested: malformed ids"))
	}
	switch e.Kind {
	case "backfill", "baseline", "incremental", "manual":
	default:
		return kafkax.Permanent(fmt.Errorf("SyncRequested: unknown kind %q", e.Kind))
	}
	var since *time.Time
	if e.Since != nil && e.Since.IsValid() {
		t := e.Since.AsTime()
		since = &t
	}
	batch := int(e.BatchSize)
	if batch < 1 || batch > 100 {
		batch = 25
	}
	var hist *string
	if e.Kind == "incremental" || e.Kind == "manual" {
		var h string
		err := tx.QueryRow(ctx, `SELECT history_id FROM sync_checkpoints WHERE user_id=$1 AND account_id=$2 AND instance_id=$3`, userID, aid, iid).Scan(&h)
		switch {
		case err == nil:
			hist = &h
		case errors.Is(err, pgx.ErrNoRows):
			// no checkpoint yet: bounded backfill instead of an unbounded one
			if since == nil {
				t := time.Now().Add(-recoveryWindow)
				since = &t
			}
		default:
			return err
		}
	}
	if (e.Kind == "backfill") && since == nil {
		t := time.Now().Add(-recoveryWindow)
		since = &t
	}
	_, err := tx.Exec(ctx, `INSERT INTO sync_runs(execution_id,user_id,account_id,instance_id,correlation_id,kind,start_history_id,since,batch_size)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (execution_id) DO UPDATE SET status='queued', next_run_at=now(), updated_at=now() WHERE sync_runs.status='paused'`,
		eid, userID, aid, iid, corrID, e.Kind, hist, since, batch)
	return err
}

// RunWorker claims due sync runs and executes them with bounded concurrency until ctx ends.
func (s *Service) RunWorker(ctx context.Context) error {
	sem := make(chan struct{}, max(1, s.cfg.WorkerConcurrency))
	var wg sync.WaitGroup
	t := time.NewTicker(s.cfg.PollInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return nil
		case <-t.C:
		}
		free := cap(sem) - len(sem)
		if free == 0 {
			continue
		}
		ids, err := s.claim(ctx, free)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Warn("claim sync runs", "err", err)
			}
			continue
		}
		for _, id := range ids {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() { <-sem; wg.Done() }()
				s.execute(ctx, id)
			}()
		}
	}
}

// claim locks up to n due runs (SKIP LOCKED makes this safe across replicas).
func (s *Service) claim(ctx context.Context, n int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `UPDATE sync_runs SET status='running', locked_until=now()+make_interval(secs => $2::float8), updated_at=now()
		WHERE execution_id IN (SELECT execution_id FROM sync_runs WHERE status IN ('queued','running') AND next_run_at<=now()
		  AND (locked_until IS NULL OR locked_until<now()) ORDER BY next_run_at LIMIT $1 FOR UPDATE SKIP LOCKED)
		RETURNING execution_id`, n, lockTTL.Seconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Service) execute(ctx context.Context, id uuid.UUID) {
	r, err := scanRun(s.pool.QueryRow(ctx, `SELECT `+runCols+` FROM sync_runs WHERE execution_id=$1`, id))
	if err != nil {
		return
	}
	log := s.log.With("corr", r.corr, "execution", r.id, "kind", r.kind)
	err = s.list(ctx, r, log)
	switch {
	case err == nil, errors.Is(err, errStopped), ctx.Err() != nil:
		// finished, paused/cancelled/deleted, or shutting down (lock expiry re-claims it)
	default:
		s.handleErr(ctx, r, err, log)
	}
	s.pool.Exec(context.WithoutCancel(ctx), `UPDATE sync_runs SET locked_until=NULL WHERE execution_id=$1`, id)
}

func (s *Service) accountInfo(ctx context.Context, id uuid.UUID) (email, st string, err error) {
	err = s.pool.QueryRow(ctx, `SELECT email, status FROM connected_accounts WHERE id=$1`, id).Scan(&email, &st)
	return
}

// stopped re-reads the run status; paused/cancelled/deleted runs stop at the next checkpoint.
func (s *Service) stopped(ctx context.Context, id uuid.UUID) (bool, error) {
	var st string
	err := s.pool.QueryRow(ctx, `SELECT status FROM sync_runs WHERE execution_id=$1`, id).Scan(&st)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil
	}
	return st != "running", err
}

// list enumerates the mailbox page by page (backfill via Search, incremental via History), checkpointing
// after every page. It mirrors the legacy syncer.list behaviour.
func (s *Service) list(ctx context.Context, r *run, log *slog.Logger) error {
	email, accStatus, err := s.accountInfo(ctx, r.accountID)
	if errors.Is(err, pgx.ErrNoRows) {
		return s.failRun(ctx, r, "connected account not found", false)
	}
	if err != nil {
		return err
	}
	switch accStatus {
	case "active":
	case "disconnected":
		_, err := s.pool.Exec(ctx, `UPDATE sync_runs SET status='cancelled', updated_at=now() WHERE execution_id=$1`, r.id)
		return err
	default:
		return s.failRun(ctx, r, "Gmail authorization expired or was revoked. Please reauthorize.", true)
	}
	c := s.mail.For(r.userID, r.accountID)

	if r.newHistory == nil {
		_, h, err := c.Profile(ctx)
		if err != nil {
			return err
		}
		// Captured BEFORE listing so messages arriving mid-run are caught by the next incremental run.
		if _, err := s.pool.Exec(ctx, `UPDATE sync_runs SET pending_history_id=$2 WHERE execution_id=$1`, r.id, h); err != nil {
			return err
		}
		r.newHistory = &h
	}
	if r.kind == "baseline" {
		return s.finishBaseline(ctx, r)
	}
	useHistory := (r.kind == "incremental" || r.kind == "manual") && r.historyID != nil
	var since time.Time
	if r.since != nil {
		since = *r.since
	}
	deferred := !useHistory // backfill-style runs record while listing and emit oldest-first afterwards
	if deferred && r.listingComplete {
		return s.emitPending(ctx, r, email)
	}
	token := ""
	if r.pageToken != nil {
		token = *r.pageToken
	}
	for {
		if stop, err := s.stopped(ctx, r.id); stop || err != nil {
			return errOr(err, errStopped)
		}
		var refs []gmail.MessageRef
		var next string
		if useHistory {
			hp, err := c.History(ctx, *r.historyID, token)
			if errors.Is(err, gmail.ErrHistoryExpired) {
				// Expired cursor: fall back to a bounded backfill.
				log.Warn("history cursor expired; recovering with backfill")
				since = time.Now().Add(-recoveryWindow)
				useHistory, deferred, token = false, true, ""
				if _, err := s.pool.Exec(ctx, `UPDATE sync_runs SET kind='resync', page_token=NULL, start_history_id=NULL, since=$2, updated_at=now() WHERE execution_id=$1`, r.id, since); err != nil {
					return err
				}
				r.kind, r.historyID = "resync", nil
				continue
			}
			if err != nil {
				return err
			}
			refs, next = hp.Added, hp.NextToken
		} else {
			sp, err := c.Search(ctx, gmail.JobQuery(since), token, r.batchSize)
			if err != nil {
				return err
			}
			refs, next = sp.Refs, sp.NextToken
		}
		if err := s.enqueuePage(ctx, r, email, refs, next, useHistory, deferred); err != nil {
			return err
		}
		if next == "" {
			if deferred {
				return s.emitPending(ctx, r, email)
			}
			return nil
		}
		token = next
	}
}

func errOr(err, def error) error {
	if err != nil {
		return err
	}
	return def
}

// enqueuePage records discovered messages, emits EmailDiscovered for new/retryable ones and advances the
// checkpoint, all in one transaction (crash-safe resume). If the run was paused/cancelled meanwhile the
// transaction rolls back and nothing is emitted.
func (s *Service) enqueuePage(ctx context.Context, r *run, accountEmail string, refs []gmail.MessageRef, next string, prefilter, deferred bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	enq, dups := 0, 0
	for _, ref := range refs {
		var st string
		var owner *uuid.UUID
		if deferred {
			owner = &r.id
		}
		err := tx.QueryRow(ctx, `INSERT INTO email_references(id,user_id,account_id,provider_message_id,thread_id,run_id) VALUES($1,$2,$3,$4,$5,$6)
			ON CONFLICT (account_id, provider_message_id) DO UPDATE SET
			  run_id = CASE WHEN EXCLUDED.run_id IS NOT NULL AND email_references.status NOT IN ('processed','irrelevant') THEN EXCLUDED.run_id ELSE email_references.run_id END,
			  list_seq = CASE WHEN EXCLUDED.run_id IS NOT NULL AND email_references.status NOT IN ('processed','irrelevant') THEN nextval('email_references_list_seq') ELSE email_references.list_seq END,
			  emitted_at = CASE WHEN EXCLUDED.run_id IS NOT NULL AND email_references.status NOT IN ('processed','irrelevant') THEN NULL ELSE email_references.emitted_at END,
			  status = CASE WHEN email_references.status='failed' AND NOT email_references.permanent THEN 'pending' ELSE email_references.status END,
			  reemit_count = CASE WHEN email_references.status='failed' AND NOT email_references.permanent THEN email_references.reemit_count+1 ELSE email_references.reemit_count END,
			  error = CASE WHEN email_references.status='failed' AND NOT email_references.permanent THEN NULL ELSE email_references.error END,
			  updated_at = now()
			RETURNING status`, uuid.New(), r.userID, r.accountID, ref.ID, ref.ThreadID, owner).Scan(&st)
		if err != nil {
			return err
		}
		if st == "processed" || st == "irrelevant" || st == "failed" { // failed here = failed permanently: not retried
			dups++
			continue
		}
		if deferred {
			continue // emitted oldest-first once the whole listing is recorded
		}
		if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), &eventsv1.EmailDiscovered{
			ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), AccountId: r.accountID.String(), AccountEmail: accountEmail,
			MessageId: ref.ID, ThreadId: ref.ThreadID, Prefilter: prefilter}); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE email_references SET last_execution_id=$3, emitted_at=now() WHERE account_id=$1 AND provider_message_id=$2`, r.accountID, ref.ID, r.id); err != nil {
			return err
		}
		enq++
	}
	var tok *string
	if next != "" {
		tok = &next
	}
	var discovered, duplicates, enqueued, perr int
	var done bool
	var newHist *string
	err = tx.QueryRow(ctx, `UPDATE sync_runs SET discovered=discovered+$2, duplicates=duplicates+$3, enqueued=enqueued+$4,
		page_token=$5::text, attempts=0, updated_at=now(),
		listing_complete=($5::text IS NULL),
		listing_done=($5::text IS NULL AND NOT $6::boolean),
		status=CASE WHEN $5::text IS NULL AND NOT $6::boolean THEN 'completed' ELSE status END
		WHERE execution_id=$1 AND status='running'
		RETURNING discovered, duplicates, enqueued, provider_errors, listing_done, pending_history_id`,
		r.id, len(refs), dups, enq, tok, deferred).Scan(&discovered, &duplicates, &enqueued, &perr, &done, &newHist)
	if errors.Is(err, pgx.ErrNoRows) {
		return errStopped // paused/cancelled/deleted while this page was fetched
	}
	if err != nil {
		return err
	}
	prog := &eventsv1.SyncListingProgress{ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), Discovered: int32(discovered),
		Duplicates: int32(duplicates), Enqueued: int32(enqueued), ListingDone: done, ProviderErrors: int32(perr)}
	if newHist != nil {
		prog.NewHistoryId = *newHist
	}
	if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), prog); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *run) scope() events.Scope {
	return events.Scope{InstanceID: r.instanceID.String(), ExecutionID: r.id.String()}
}

// finishBaseline completes a "start tracking from now" run: the provider cursor captured before this point is the
// pending checkpoint (promoted when the execution completes), and nothing is discovered.
func (s *Service) finishBaseline(ctx context.Context, r *run) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var perr int
	var pending *string
	err = tx.QueryRow(ctx, `UPDATE sync_runs SET status='completed', listing_done=true, updated_at=now(), attempts=0
		WHERE execution_id=$1 AND status='running' RETURNING provider_errors, pending_history_id`, r.id).Scan(&perr, &pending)
	if errors.Is(err, pgx.ErrNoRows) {
		return errStopped
	}
	if err != nil {
		return err
	}
	prog := &eventsv1.SyncListingProgress{ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), ListingDone: true, ProviderErrors: int32(perr)}
	if pending != nil {
		prog.NewHistoryId = *pending
	}
	if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), prog); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// handleErr applies the retry policy for a failed listing step.
func (s *Service) handleErr(ctx context.Context, r *run, err error, log *slog.Logger) {
	ctx = context.WithoutCancel(ctx)
	var rl *gmail.RateLimitError
	switch {
	case errors.Is(err, gmail.ErrAuth):
		log.Warn("gmail authorization failed")
		s.failRun(ctx, r, "Gmail authorization expired or was revoked. Please reauthorize.", true)
	case errors.As(err, &rl):
		log.Warn("gmail rate limited", "retry_after", rl.RetryAfter)
		// the checkpoint persists; resume from the same page after the provider's delay
		s.pool.Exec(ctx, `UPDATE sync_runs SET next_run_at=now()+make_interval(secs => $2::float8), provider_errors=provider_errors+1, updated_at=now() WHERE execution_id=$1`,
			r.id, rl.RetryAfter.Seconds())
	default:
		attempts := r.attempts + 1
		log.Warn("gmail provider error", "attempt", attempts, "err", err)
		if attempts >= maxProviderAttempts {
			s.failRun(ctx, r, "Gmail provider error: "+err.Error(), false)
			return
		}
		backoff := min(time.Duration(1<<attempts)*5*time.Second, 5*time.Minute)
		s.pool.Exec(ctx, `UPDATE sync_runs SET attempts=$2, next_run_at=now()+make_interval(secs => $3::float8), provider_errors=provider_errors+1, updated_at=now() WHERE execution_id=$1`,
			r.id, attempts, backoff.Seconds())
	}
}

// failRun ends the run as failed and emits SyncFailed (+ AccountStatusChanged when authorization was lost).
func (s *Service) failRun(ctx context.Context, r *run, reason string, reauth bool) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `UPDATE sync_runs SET status='failed', error=$2, updated_at=now() WHERE execution_id=$1 AND status IN ('queued','running')`, r.id, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errStopped
	}
	if reauth {
		if err := s.markExpired(ctx, tx, r.accountID); err != nil {
			return err
		}
	}
	if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), &eventsv1.SyncFailed{
		ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), Reason: reason, ReauthRequired: reauth}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// emitPending emits EmailDiscovered for the run's pending references in REVERSE listing order (a backfill lists
// newest first, so this is oldest first) in bounded transactional batches. Each reference is marked emitted in
// the same transaction as its event, so a crash and restart resumes without gaps or duplicates. The run is only
// completed (listing_done=true) in the transaction that emits the last event; `enqueued` counts emitted events.
func (s *Service) emitPending(ctx context.Context, r *run, accountEmail string) error {
	for {
		if stop, err := s.stopped(ctx, r.id); stop || err != nil {
			return errOr(err, errStopped)
		}
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		done, err := func() (bool, error) {
			defer tx.Rollback(ctx)
			type ref struct {
				id          uuid.UUID
				msg, thread string
			}
			rows, err := tx.Query(ctx, `SELECT id, provider_message_id, thread_id FROM email_references
				WHERE run_id=$1 AND user_id=$2 AND status='pending' AND emitted_at IS NULL
				ORDER BY list_seq DESC LIMIT $3 FOR UPDATE`, r.id, r.userID, r.batchSize)
			if err != nil {
				return false, err
			}
			var batch []ref
			for rows.Next() {
				var x ref
				if err := rows.Scan(&x.id, &x.msg, &x.thread); err != nil {
					rows.Close()
					return false, err
				}
				batch = append(batch, x)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return false, err
			}
			for _, x := range batch {
				if _, err := tx.Exec(ctx, `UPDATE email_references SET emitted_at=now(), last_execution_id=$2 WHERE id=$1`, x.id, r.id); err != nil {
					return false, err
				}
				if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), &eventsv1.EmailDiscovered{
					ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), AccountId: r.accountID.String(), AccountEmail: accountEmail,
					MessageId: x.msg, ThreadId: x.thread}); err != nil {
					return false, err
				}
			}
			last := len(batch) < r.batchSize
			var discovered, duplicates, enqueued, perr int
			var newHist *string
			err = tx.QueryRow(ctx, `UPDATE sync_runs SET enqueued=enqueued+$2, listing_done=$3, attempts=0, updated_at=now(),
				status=CASE WHEN $3 THEN 'completed' ELSE status END
				WHERE execution_id=$1 AND status='running'
				RETURNING discovered, duplicates, enqueued, provider_errors, pending_history_id`, r.id, len(batch), last).
				Scan(&discovered, &duplicates, &enqueued, &perr, &newHist)
			if errors.Is(err, pgx.ErrNoRows) {
				return false, errStopped
			}
			if err != nil {
				return false, err
			}
			prog := &eventsv1.SyncListingProgress{ExecutionId: r.id.String(), InstanceId: r.instanceID.String(), Discovered: int32(discovered),
				Duplicates: int32(duplicates), Enqueued: int32(enqueued), ListingDone: last, ProviderErrors: int32(perr)}
			if newHist != nil {
				prog.NewHistoryId = *newHist
			}
			if err := outbox.EmitScoped(ctx, tx, producerName, events.TopicEmail, r.userID.String(), r.corr, r.scope(), prog); err != nil {
				return false, err
			}
			return last, tx.Commit(ctx)
		}()
		if err != nil || done {
			return err
		}
		if s.afterEmitBatch != nil {
			if err := s.afterEmitBatch(); err != nil {
				return err
			}
		}
	}
}
