// Package architecture enforces the microservice boundaries inside the monorepo: services are separate
// programs and may only share the platform library and generated contracts, never each other's code.
package architecture

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const module = "orchhub/"

var services = []string{"gateway", "orchestration", "email", "ai", "application"}

// allowedTopLevel are the only directories permitted under internal/.
var allowedTopLevel = map[string]bool{"gen": true, "platform": true, "services": true, "architecture": true}

func backendRoot(t *testing.T) string {
	t.Helper()
	wd, _ := os.Getwd() // .../backend/internal/architecture
	return filepath.Join(wd, "..", "..")
}

func imports(t *testing.T, root string, dir string) map[string][]string { // file -> imports
	out := map[string][]string{}
	filepath.WalkDir(filepath.Join(root, dir), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") {
			return nil
		}
		f, perr := parser.ParseFile(token.NewFileSet(), p, nil, parser.ImportsOnly)
		if perr != nil {
			t.Fatalf("parse %s: %v", p, perr)
		}
		for _, im := range f.Imports {
			path, _ := strconv.Unquote(im.Path.Value)
			if strings.HasPrefix(path, module) {
				out[p] = append(out[p], strings.TrimPrefix(path, module))
			}
		}
		return nil
	})
	return out
}

func allowed(imp, svc string) bool {
	switch {
	case strings.HasPrefix(imp, "internal/platform/"), strings.HasPrefix(imp, "internal/gen/"):
		return true
	case imp == "internal/services/"+svc, strings.HasPrefix(imp, "internal/services/"+svc+"/"):
		return true
	}
	return false
}

func TestServicesOnlyImportPlatformGenAndThemselves(t *testing.T) {
	root := backendRoot(t)
	for _, svc := range services {
		for _, dir := range []string{filepath.Join("internal", "services", svc), filepath.Join("cmd", svc)} {
			for file, imps := range imports(t, root, dir) {
				for _, imp := range imps {
					if !allowed(imp, svc) {
						t.Errorf("%s (service %q) imports %q: services may only import internal/platform, internal/gen and their own packages", rel(root, file), svc, imp)
					}
				}
			}
		}
	}
}

func TestPlatformDoesNotDependOnServices(t *testing.T) {
	root := backendRoot(t)
	for file, imps := range imports(t, root, filepath.Join("internal", "platform")) {
		for _, imp := range imps {
			if strings.HasPrefix(imp, "internal/services/") || (strings.HasPrefix(imp, "internal/") &&
				!strings.HasPrefix(imp, "internal/platform/") && !strings.HasPrefix(imp, "internal/gen/")) {
				t.Errorf("%s imports %q: platform must stay service-agnostic", rel(root, file), imp)
			}
		}
	}
}

func TestNoModularMonolithLeftovers(t *testing.T) {
	root := backendRoot(t)
	entries, err := os.ReadDir(filepath.Join(root, "internal"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() && !allowedTopLevel[e.Name()] {
			t.Errorf("internal/%s: code must live in internal/services/<service> or internal/platform", e.Name())
		}
	}
	if _, err := os.Stat(filepath.Join(root, "cmd", "server")); err == nil {
		t.Errorf("cmd/server: the single-process monolith entrypoint must not exist")
	}
	for _, svc := range services {
		for _, f := range []string{"main.go", "Dockerfile"} {
			if _, err := os.Stat(filepath.Join(root, "cmd", svc, f)); err != nil {
				t.Errorf("cmd/%s/%s missing: every service needs its own executable and Dockerfile", svc, f)
			}
		}
	}
}

func rel(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil {
		return filepath.ToSlash(r)
	}
	return p
}
