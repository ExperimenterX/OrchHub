package config

import "testing"

func TestDatabaseURLForModes(t *testing.T) {
	t.Setenv("DATABASE_URL", "local-url")
	t.Setenv("GATEWAY_DATABASE_URL", "gw-url")
	t.Setenv("DATABASE_MODE", "")
	if got := DatabaseURLFor("gateway"); got != "local-url" {
		t.Fatalf("local mode: %q", got)
	}
	t.Setenv("DATABASE_MODE", "supabase")
	if got := DatabaseURLFor("gateway"); got != "gw-url" {
		t.Fatalf("supabase mode: %q", got)
	}
	if got := DatabaseURLFor("ai"); got != "" { // no silent fallback to DATABASE_URL
		t.Fatalf("supabase mode must not fall back, got %q", got)
	}
}
