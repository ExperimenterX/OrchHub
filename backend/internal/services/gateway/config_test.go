package gateway

import "testing"

func TestConfigDefaultsAndValidation(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	if err := LoadConfig().Validate(); err == nil {
		t.Fatal("DATABASE_URL must be required")
	}
	t.Setenv("DATABASE_URL", "postgres://x")
	c := LoadConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Schema != "identity" {
		t.Fatalf("default schema = %q", c.Schema)
	}
	if c.GoogleConfigured() {
		t.Fatal("placeholder Google credentials must read as not configured")
	}
	t.Setenv("GOOGLE_CLIENT_ID", "real.apps.googleusercontent.com")
	t.Setenv("GOOGLE_CLIENT_SECRET", "secret")
	if !LoadConfig().GoogleConfigured() {
		t.Fatal("real credentials must read as configured")
	}
	t.Setenv("PUBLIC_URL", "https://orchhub.example.com")
	if c := LoadConfig(); !c.Secure() || !c.RemoteHTTPS() {
		t.Fatal("https public url => secure cookies")
	}
	t.Setenv("PUBLIC_URL", "http://localhost:15173")
	if c := LoadConfig(); c.Secure() {
		t.Fatal("http => no Secure attribute")
	}
}

func TestDevAuthFailsClosedOutsideLocalDevelopment(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://x")
	t.Setenv("DEV_AUTH", "true")
	for _, ok := range []string{"http://localhost:15173", "http://127.0.0.1:8080", "http://orchhub.local", "https://localhost"} {
		t.Setenv("PUBLIC_URL", ok)
		if err := LoadConfig().Validate(); err != nil {
			t.Errorf("%s must be allowed for dev auth: %v", ok, err)
		}
	}
	for _, bad := range []string{"https://orchhub.example.com", "http://203.0.113.9:8080", "http://app.internal.corp", "not a url", ""} {
		t.Setenv("PUBLIC_URL", bad)
		if bad == "" {
			t.Setenv("PUBLIC_URL", "http://")
		}
		if err := LoadConfig().Validate(); err == nil {
			t.Errorf("%q: DEV_AUTH with a non-local PUBLIC_URL must refuse to start", bad)
		}
	}
	t.Setenv("PUBLIC_URL", "http://localhost:8080")
	t.Setenv("ENV", "production")
	if err := LoadConfig().Validate(); err == nil {
		t.Error("DEV_AUTH with ENV=production must refuse to start")
	}
	// explicit test-only override
	t.Setenv("ALLOW_INSECURE_DEV_AUTH_FOR_TESTS", "true")
	if err := LoadConfig().Validate(); err != nil {
		t.Errorf("override: %v", err)
	}
	// without DEV_AUTH nothing is restricted
	t.Setenv("ALLOW_INSECURE_DEV_AUTH_FOR_TESTS", "")
	t.Setenv("DEV_AUTH", "false")
	t.Setenv("PUBLIC_URL", "https://orchhub.example.com")
	if err := LoadConfig().Validate(); err != nil {
		t.Errorf("prod without dev auth: %v", err)
	}
}
