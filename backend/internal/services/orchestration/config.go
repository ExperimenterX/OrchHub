// Package orchestration is the Orchestration Service: orchestrator catalog, per-user instances, sync runs,
// scheduling and completion tracking. It talks to other services only through gRPC (email, ai) and Kafka.
package orchestration

import (
	"time"

	"orchhub/internal/platform/config"
)

const (
	Name     = "orchestration"
	Schema   = "orchestration"
	consumer = "orchestration"
)

type Config struct {
	config.Common
	EmailAddr         string
	AIAddr            string
	SchedulerInterval time.Duration
	StallAfter        time.Duration // executions without progress for this long are failed (watchdog)
	ReconcileGrace    time.Duration // silent executions are re-driven (from PostgreSQL state) after this long
}

func LoadConfig() Config {
	return Config{
		Common:            config.LoadCommon(Name, Schema),
		EmailAddr:         config.Str("EMAIL_ADDR", "email:9000"),
		AIAddr:            config.Str("AI_ADDR", "ai:9000"),
		SchedulerInterval: config.Seconds("SCHEDULER_INTERVAL_SECONDS", 60*time.Second),
		StallAfter:        time.Duration(config.Int("EXECUTION_STALL_MINUTES", 30)) * time.Minute,
		ReconcileGrace:    config.Seconds("RECONCILE_GRACE_SECONDS", ReconcileDefaultGrace),
	}
}
