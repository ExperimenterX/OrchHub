// Package pg connects a service to Postgres/Supabase restricted to the schema it owns, and runs that
// service's embedded migrations inside that schema. A service's DB role has privileges on its own
// schema only (see db/bootstrap.sql), so cross-service table access is impossible by construction.
package pg

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ident = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// DBTX is satisfied by *pgxpool.Pool and pgx.Tx.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Connect opens a pool whose every session has search_path = schema (and nothing else).
//
// Pool behaviour is conservative and configurable through the environment (hosted databases cap connections):
//
//	DB_MAX_CONNS (default 6)  DB_MIN_CONNS (0)  DB_CONNECT_TIMEOUT_SECONDS (10)
//	DB_MAX_CONN_LIFETIME_MINUTES (30)  DB_MAX_CONN_IDLE_MINUTES (5)  DB_HEALTHCHECK_SECONDS (30)
//
// With DATABASE_MODE=supabase it additionally refuses administrative roles and the transaction pooler (port 6543):
// services need session semantics (search_path, advisory locks, prepared statements).
func Connect(ctx context.Context, url, schema string) (*pgxpool.Pool, error) {
	if !ident.MatchString(schema) {
		return nil, fmt.Errorf("invalid schema name %q", schema)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("invalid database URL (special characters in the password must be percent-encoded): %s", redactParseErr(err))
	}
	if err := checkRole(cfg.ConnConfig); err != nil {
		return nil, err
	}
	cfg.MaxConns = int32(envInt("DB_MAX_CONNS", 6))
	cfg.MinConns = int32(envInt("DB_MIN_CONNS", 0))
	cfg.MaxConnLifetime = time.Duration(envInt("DB_MAX_CONN_LIFETIME_MINUTES", 30)) * time.Minute
	cfg.MaxConnIdleTime = time.Duration(envInt("DB_MAX_CONN_IDLE_MINUTES", 5)) * time.Minute
	cfg.HealthCheckPeriod = time.Duration(envInt("DB_HEALTHCHECK_SECONDS", 30)) * time.Second
	cfg.ConnConfig.ConnectTimeout = time.Duration(envInt("DB_CONNECT_TIMEOUT_SECONDS", 10)) * time.Second
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "orchhub-" + schema
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, "SET search_path TO "+schema)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return pool, nil
}

// checkRole enforces, in supabase mode, that a service never runs with an administrative connection.
func checkRole(c *pgx.ConnConfig) error {
	if os.Getenv("DATABASE_MODE") != "supabase" {
		return nil
	}
	user := strings.ToLower(c.User)
	base := user
	if i := strings.Index(user, "."); i > 0 { // Supavisor pooler usernames are <role>.<project-ref>
		base = user[:i]
	}
	switch base {
	case "postgres", "supabase_admin", "supabase_auth_admin", "supabase_storage_admin", "service_role", "authenticator", "dashboard_user":
		return fmt.Errorf("refusing to run a service with the administrative database role %q: use the service-specific *_DATABASE_URL", base)
	}
	if c.Port == 6543 {
		return fmt.Errorf("the Supabase transaction pooler (port 6543) is not supported: use the session pooler (port 5432) or a direct connection")
	}
	return nil
}

func envInt(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			return n
		}
	}
	return d
}

// redactParseErr keeps pgx parse errors (which can echo the URL) free of credentials.
func redactParseErr(err error) string {
	m := err.Error()
	if i := strings.Index(m, "://"); i >= 0 {
		return "failed to parse connection string"
	}
	return m
}

// Migrate applies the *.sql files of dir (lexical order) inside the connection's schema.
// The schema itself is created by db/bootstrap.sql (it needs privileges the service role must not have).
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string, fsys fs.FS, dir string) error {
	if !ident.MatchString(schema) {
		return fmt.Errorf("invalid schema name %q", schema)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return fmt.Errorf("schema %s not usable (was db/bootstrap.sql applied?): %w", schema, err)
	}
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return err
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, n := range names {
		b, err := fs.ReadFile(fsys, dir+"/"+n)
		if err != nil {
			return err
		}
		if err := applyOne(ctx, pool, schema, n, string(b)); err != nil {
			return err
		}
	}
	return nil
}

func applyOne(ctx context.Context, pool *pgxpool.Pool, schema, name, sql string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	// one migrator at a time per schema
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "migrate:"+schema); err != nil {
		return err
	}
	var done bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE name=$1)`, name).Scan(&done); err != nil {
		return err
	}
	if done {
		return nil
	}
	if _, err := tx.Exec(ctx, sql); err != nil {
		return fmt.Errorf("migration %s: %w", name, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(name) VALUES($1)`, name); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
