// Command application is the Application Service executable (system of record for job applications).
package main

import (
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/application"
)

func main() {
	runtime.Run("application", config.Str("HEALTH_ADDR", ":8081"), application.Setup)
}
