// Command gateway is the API Gateway service (GraphQL, WebSocket, auth). One process, one service.
package main

import (
	"orchhub/internal/platform/config"
	"orchhub/internal/platform/runtime"
	"orchhub/internal/services/gateway"
)

func main() {
	runtime.Run("gateway", config.Str("HEALTH_ADDR", ":8081"), gateway.Setup)
}
