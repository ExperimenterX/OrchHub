// Command ai runs the AI Service (email classification / extraction).
package main

import (
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/ai"
)

func main() {
	runtime.Run("ai", config.Str("HEALTH_ADDR", ":8081"), ai.Setup)
}
