// Command email runs the Email Integration Service.
package main

import (
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/email"
)

func main() {
	runtime.Run("email", config.Str("HEALTH_ADDR", ":8081"), email.Setup)
}
