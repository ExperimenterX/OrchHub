// Package pgtest gives tests an isolated, freshly migrated schema (TEST_DATABASE_URL). Tests are skipped
// when no database is configured. No real Gmail/LLM/Kafka access is ever needed by unit tests.
package pgtest

import (
	"context"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"orchhub/internal/platform/pg"
)

// Pool creates schema t_<random>, applies the service migrations found in fsys/dir inside it and returns a
// pool whose search_path is that schema. The schema is dropped when the test ends.
func Pool(t testing.TB, fsys fs.FS, dir string) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("t_%d_%d", time.Now().UnixNano(), rand.Intn(1000))
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.Connect(ctx, url, schema)
	if err != nil {
		t.Fatal(err)
	}
	if err := pg.Migrate(ctx, pool, schema, fsys, dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})
	return pool
}
