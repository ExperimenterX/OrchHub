package pg

import (
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestCheckRoleRefusesAdminInSupabaseMode(t *testing.T) {
	t.Setenv("DATABASE_MODE", "supabase")
	for _, url := range []string{
		"postgresql://postgres.abcdefghijklmnopqrst:x@h:5432/postgres",
		"postgresql://postgres:x@h:5432/postgres",
		"postgresql://supabase_admin:x@h:5432/postgres",
		"postgresql://svc_gateway.abcdefghijklmnopqrst:x@h:6543/postgres",
	} {
		c, err := pgx.ParseConfig(url)
		if err != nil {
			t.Fatal(err)
		}
		if err := checkRole(c); err == nil {
			t.Errorf("%s should be refused", c.User)
		}
	}
	ok, _ := pgx.ParseConfig("postgresql://svc_gateway.abcdefghijklmnopqrst:x@h:5432/postgres")
	if err := checkRole(ok); err != nil {
		t.Errorf("service role refused: %v", err)
	}
}

func TestCheckRoleLocalModeAllowsAnything(t *testing.T) {
	t.Setenv("DATABASE_MODE", "local")
	c, _ := pgx.ParseConfig("postgresql://postgres:x@h:5432/postgres")
	if err := checkRole(c); err != nil {
		t.Fatal(err)
	}
}
