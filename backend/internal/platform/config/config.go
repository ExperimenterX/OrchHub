// Package config provides tiny helpers to read service configuration from environment variables.
// Each service defines its own typed Config in its own package; nothing here is shared state.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

func Str(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func Bool(k string, d bool) bool {
	if v := os.Getenv(k); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return d
}

func Int(k string, d int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}

func Seconds(k string, d time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return time.Duration(n) * time.Second
		}
	}
	return d
}

// List splits a comma separated variable ("a:9092,b:9092").
func List(k string, d []string) []string {
	v := os.Getenv(k)
	if v == "" {
		return d
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Common holds the settings every service has.
type Common struct {
	Name         string
	HealthAddr   string // /healthz /readyz
	GRPCAddr     string // empty = this service exposes no gRPC server
	DatabaseURL  string
	DatabaseMode string // local | supabase (DATABASE_MODE)
	Schema       string // the service-owned Postgres schema
	KafkaBrokers []string
	Dev          bool
}

// DatabaseMode is DATABASE_MODE: "local" (default; the compose Postgres, DATABASE_URL) or "supabase" (a hosted
// database; each service reads ONLY its own <SERVICE>_DATABASE_URL and never the administrative URL).
func DatabaseMode() string {
	if m := strings.ToLower(strings.TrimSpace(os.Getenv("DATABASE_MODE"))); m != "" {
		return m
	}
	return "local"
}

// DatabaseURLFor resolves the connection string of one service. In supabase mode it is strictly the service-specific
// variable (GATEWAY_DATABASE_URL, ORCHESTRATION_DATABASE_URL, EMAIL_DATABASE_URL, AI_DATABASE_URL,
// APPLICATION_DATABASE_URL): no fallback to DATABASE_URL, so a service can never silently run against the wrong database.
func DatabaseURLFor(service string) string {
	if DatabaseMode() == "supabase" {
		return os.Getenv(strings.ToUpper(service) + "_DATABASE_URL")
	}
	return os.Getenv("DATABASE_URL")
}

// LoadCommon reads the shared variables. defaultSchema is also the default Postgres schema name.
func LoadCommon(name, schema string) Common {
	return Common{
		Name:         name,
		HealthAddr:   Str("HEALTH_ADDR", ":8081"),
		GRPCAddr:     Str("GRPC_ADDR", ":9000"),
		DatabaseURL:  DatabaseURLFor(name),
		DatabaseMode: DatabaseMode(),
		Schema:       Str("DB_SCHEMA", schema),
		KafkaBrokers: List("KAFKA_BROKERS", []string{"localhost:9092"}),
		Dev:          Bool("DEV_MODE", false),
	}
}

// Require returns an error naming every empty variable.
func Require(vals map[string]string) error {
	var missing []string
	for k, v := range vals {
		if v == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required configuration: %s", strings.Join(missing, ", "))
	}
	return nil
}
