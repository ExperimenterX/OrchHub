package orchestration

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"orchhub/internal/platform/pg"
)

// TestMigration002EvolvesOldShape applies ONLY 001 (what dev databases already have), inserts old-shape rows, applies
// 002 and checks the data was carried over non-destructively. A second part checks that a fresh 001+002 database has
// the same final shape (templates seeded, constraints in place).
func TestMigration002EvolvesOldShape(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := fmt.Sprintf("t_mig_%d_%d", time.Now().UnixNano(), rand.Intn(1000))
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") })
	pool, err := pg.Connect(ctx, url, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	sql001, err := migrationsFS.ReadFile("migrations/001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	only001 := fstest.MapFS{"migrations/001_init.sql": &fstest.MapFile{Data: sql001}}
	if err := pg.Migrate(ctx, pool, schema, only001, "migrations"); err != nil {
		t.Fatal(err)
	}

	// ---- old-shape data ----
	u1, u2, u3 := uuid.New(), uuid.New(), uuid.New()
	accA, accB, accC, accD := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	inst := func(user, acc uuid.UUID, st string, age time.Duration, cfg string) uuid.UUID {
		id := uuid.New()
		ts := time.Now().Add(-age)
		if _, err := pool.Exec(ctx, `INSERT INTO orchestrator_instances(id,user_id,definition_id,account_id,account_email,account_status,status,config,history_id,last_run_at,created_at,updated_at)
			VALUES($1,$2,'job-application',$3,'a@example.com','active',$4,$5,'h-old',$6,$6,$6)`, id, user, acc, st, cfg, ts); err != nil {
			t.Fatal(err)
		}
		return id
	}
	job := func(inst, user uuid.UUID, kind, st string) uuid.UUID {
		id := uuid.New()
		if _, err := pool.Exec(ctx, `INSERT INTO sync_jobs(id,user_id,instance_id,kind,status,new_history_id,correlation_id,processed,enqueued) VALUES($1,$2,$3,$4,$5,'nh',$6,2,2)`,
			id, user, inst, kind, st, uuid.NewString()); err != nil {
			t.Fatal(err)
		}
		return id
	}
	_ = accA
	dupNew := inst(u1, accB, "enabled", time.Hour, `{"history_days":365,"sync_interval_minutes":30,"batch_size":25}`)
	newDone := job(dupNew, u1, "resync", "completed")
	disabled := inst(u2, accC, "disabled", time.Hour, `{}`)
	paused := inst(u3, accD, "paused", time.Hour, `{"sync_interval_minutes":20}`)
	pausedJob := job(paused, u3, "manual", "paused")
	pool.Exec(ctx, `INSERT INTO sync_job_settled(sync_job_id,message_id,outcome) VALUES($1,'m1','created')`, newDone)

	// ---- apply 002 (the full embedded set; 001 is already recorded) ----
	if err := pg.Migrate(ctx, pool, schema, migrationsFS, "migrations"); err != nil {
		t.Fatalf("002: %v", err)
	}
	if err := pg.Migrate(ctx, pool, schema, migrationsFS, "migrations"); err != nil { // idempotent
		t.Fatal(err)
	}

	count := func(q string, args ...any) (n int) {
		t.Helper()
		if err := pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return
	}
	str := func(q string, args ...any) (s string) {
		t.Helper()
		if err := pool.QueryRow(ctx, q, args...).Scan(&s); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return
	}
	// templates: renamed, extended, 3 coming-soon seeds
	if n := count(`SELECT count(*) FROM orchestrator_templates`); n != 4 {
		t.Fatalf("templates: %d", n)
	}
	if s := str(`SELECT name||'/'||availability FROM orchestrator_templates WHERE id='job-application'`); s != "Job Application Tracking/available" {
		t.Fatalf("job template: %s", s)
	}
	if n := count(`SELECT count(*) FROM orchestrator_templates WHERE availability='coming_soon'`); n != 3 {
		t.Fatalf("coming soon: %d", n)
	}
	// the single instance survives unchanged (nothing is merged or deleted)
	if n := count(`SELECT count(*) FROM orchestrator_instances WHERE user_id=$1`, u1); n != 1 {
		t.Fatalf("u1 instances: %d", n)
	}
	// executions kept, kinds mapped
	if n := count(`SELECT count(*) FROM executions WHERE instance_id=$1`, dupNew); n != 1 {
		t.Fatalf("executions of instance: %d", n)
	}
	if s := str(`SELECT kind||'/'||status FROM executions WHERE id=$1`, newDone); s != "backfill/completed" {
		t.Fatalf("resync: %s", s)
	}
	if s := str(`SELECT kind FROM executions WHERE id=$1`, pausedJob); s != "manual" {
		t.Fatalf("manual: %s", s)
	}
	if s := str(`SELECT pending_history_id FROM executions WHERE id=$1`, newDone); s != "nh" {
		t.Fatalf("pending_history_id: %s", s)
	}
	if n := count(`SELECT count(*) FROM execution_messages WHERE execution_id=$1 AND message_id='m1' AND outcome='created'`, newDone); n != 1 {
		t.Fatal("settled message lost")
	}
	// statuses and onboarding
	if s := str(`SELECT status||'/'||(onboarding_completed_at IS NOT NULL)::text FROM orchestrator_instances WHERE id=$1`, dupNew); s != "active/true" {
		t.Fatalf("enabled -> %s", s)
	}
	if s := str(`SELECT status||'/'||(onboarding_completed_at IS NOT NULL)::text FROM orchestrator_instances WHERE id=$1`, disabled); s != "disabled/false" {
		t.Fatalf("disabled -> %s", s)
	}
	if s := str(`SELECT status||'/'||(onboarding_completed_at IS NOT NULL)::text FROM orchestrator_instances WHERE id=$1`, paused); s != "paused/true" {
		t.Fatalf("paused -> %s", s)
	}
	// schedules backfilled from config
	if s := str(`SELECT interval_minutes::text||'/'||enabled::text FROM schedules WHERE instance_id=$1`, dupNew); s != "30/true" {
		t.Fatalf("schedule: %s", s)
	}
	if s := str(`SELECT interval_minutes::text||'/'||enabled::text FROM schedules WHERE instance_id=$1`, paused); s != "20/false" {
		t.Fatalf("paused schedule: %s", s)
	}
	if n := count(`SELECT count(*) FROM schedules`); n != 3 {
		t.Fatalf("schedules: %d", n)
	}
	// the old cursor column is kept (not dropped) but unused
	if s := str(`SELECT history_id FROM orchestrator_instances WHERE id=$1`, dupNew); s != "h-old" {
		t.Fatalf("history_id: %s", s)
	}
	// new constraints
	if _, err := pool.Exec(ctx, `INSERT INTO orchestrator_instances(id,user_id,template_id,status) VALUES($1,$2,'job-application','active')`, uuid.New(), u1); err == nil {
		t.Fatal("UNIQUE(user_id, template_id) not enforced")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orchestrator_instances(id,user_id,template_id,status) VALUES($1,$2,'job-application','enabled')`, uuid.New(), uuid.New()); err == nil {
		t.Fatal("old status value still accepted")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO orchestrator_instances(id,user_id,template_id,status) VALUES($1,$2,'job-application','awaiting_integration')`, uuid.New(), uuid.New()); err != nil {
		t.Fatalf("null account must be allowed: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE executions SET kind='initial' WHERE id=$1`, newDone); err == nil {
		t.Fatal("old execution kind still accepted")
	}
}

// Duplicate (user, template) instances cannot satisfy the new UNIQUE constraint. The migration must refuse to run
// (changing nothing) rather than merge or delete rows.
func TestMigration002AbortsOnDuplicateInstances(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := fmt.Sprintf("t_dup_%d_%d", time.Now().UnixNano(), rand.Intn(1000))
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE") })
	pool, err := pg.Connect(ctx, url, schema)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	sql001, _ := migrationsFS.ReadFile("migrations/001_init.sql")
	if err := pg.Migrate(ctx, pool, schema, fstest.MapFS{"migrations/001_init.sql": &fstest.MapFile{Data: sql001}}, "migrations"); err != nil {
		t.Fatal(err)
	}
	u := uuid.New()
	for i := 0; i < 2; i++ {
		if _, err := pool.Exec(ctx, `INSERT INTO orchestrator_instances(id,user_id,definition_id,account_id,account_email,account_status,status,config)
			VALUES($1,$2,'job-application',$3,'a@example.com','active','enabled','{}')`, uuid.New(), u, uuid.New()); err != nil {
			t.Fatal(err)
		}
	}
	err = pg.Migrate(ctx, pool, schema, migrationsFS, "migrations")
	if err == nil {
		t.Fatal("migration must abort when duplicate instances exist")
	}
	var n int
	pool.QueryRow(ctx, `SELECT count(*) FROM orchestrator_instances WHERE user_id=$1`, u).Scan(&n)
	if n != 2 {
		t.Fatalf("rows were changed: %d", n)
	}
	var renamed bool
	pool.QueryRow(ctx, `SELECT to_regclass('orchestrator_templates') IS NOT NULL`).Scan(&renamed)
	if renamed {
		t.Fatal("partial migration was applied; it must roll back entirely")
	}
}

// A fresh database ends up with the same shape through 001+002.
func TestFreshDatabaseFinalShape(t *testing.T) {
	pool := setupPool(t)
	ctx := context.Background()
	for _, tbl := range []string{"orchestrator_templates", "orchestrator_instances", "executions", "schedules", "execution_messages", "audit_log", "outbox", "inbox"} {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, tbl).Scan(&ok); err != nil || !ok {
			t.Errorf("table %s missing", tbl)
		}
	}
	var n int
	pool.QueryRow(ctx, `SELECT count(*) FROM orchestrator_templates`).Scan(&n)
	if n != 4 {
		t.Fatalf("templates %d", n)
	}
}

func setupPool(t *testing.T) *pgxpool.Pool { return setup(t).pool }
