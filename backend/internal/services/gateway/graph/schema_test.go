package graph_test

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"orchhub/internal/services/gateway/graph"
)

// The embedded schema and docs/graphql-schema.graphql (the contract the frontend codes against) must be identical.
func TestSchemaMatchesDocs(t *testing.T) {
	_, file, _, _ := runtime.Caller(0) // .../backend/internal/services/gateway/graph/schema_test.go
	docs := filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "..", "docs", "graphql-schema.graphql")
	want, err := os.ReadFile(docs)
	if err != nil {
		t.Fatalf("cannot read the contract %s: %v", docs, err)
	}
	if graph.Schema != string(want) {
		t.Fatal("graph/schema.graphql differs from docs/graphql-schema.graphql: copy the docs file over graph/schema.graphql (the docs file is authoritative)")
	}
}

func TestSchemaParses(t *testing.T) {
	if _, err := graph.NewSchema(&graph.Root{}, 8); err != nil {
		t.Fatal(err)
	}
}
