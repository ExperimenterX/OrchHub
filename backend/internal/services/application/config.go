package application

import "orchhub/internal/platform/config"

// Config is read from the environment (see docs/architecture.md).
type Config struct {
	config.Common
	MaxPageSize int // GRAPHQL_MAX_PAGE_SIZE: hard cap for list page sizes
}

func LoadConfig() Config {
	return Config{
		Common:      config.LoadCommon(serviceName, "applications"),
		MaxPageSize: config.Int("GRAPHQL_MAX_PAGE_SIZE", 200),
	}
}
