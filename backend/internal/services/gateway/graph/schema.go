package graph

import _ "embed"

// Schema is the GraphQL contract. graph/schema.graphql must stay byte-identical to docs/graphql-schema.graphql
// (enforced by TestSchemaMatchesDocs); the frontend codes against the docs copy.
//
//go:embed schema.graphql
var Schema string
