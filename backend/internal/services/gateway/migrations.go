package gateway

import "embed"

// Migrations are applied at startup inside the service-owned `identity` schema.
//
//go:embed migrations/*.sql
var Migrations embed.FS
