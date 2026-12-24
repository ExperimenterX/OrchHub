// Command orchestration runs the Orchestration Service as its own process.
package main

import (
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/orchestration"
)

func main() {
	runtime.Run(orchestration.Name, config.Str("HEALTH_ADDR", ":8081"), orchestration.Setup)
}
