package core

import (
	"go/parser"
	"go/token"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestArchitecture_CoreDependencyGraphClean enforces Clean Architecture dependency boundaries:
// github.com/kannon007/AirMQ/core must remain free of heavy third-party LSM databases and telemetry bloat.
func TestArchitecture_CoreDependencyGraphClean(t *testing.T) {
	cmd := exec.Command("go", "list", "-f", "{{range .Deps}}{{.}}\n{{end}}", "github.com/kannon007/AirMQ/core")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list deps failed: %v\n%s", err, string(out))
	}

	forbidden := []string{
		"github.com/cockroachdb/pebble",
		"github.com/dgraph-io/badger",
		"github.com/getsentry/sentry-go",
		"go.opentelemetry.io/otel",
		"github.com/google/flatbuffers",
		"github.com/prometheus/client_golang",
	}

	deps := string(out)
	for _, bad := range forbidden {
		if strings.Contains(deps, bad) {
			t.Errorf("core dependency graph must NOT include %q", bad)
		}
	}
}

// TestArchitecture_RootDirectDependenciesApproved enforces that root go.mod direct dependencies
// remain strictly within the 4 approved third-party modules.
func TestArchitecture_RootDirectDependenciesApproved(t *testing.T) {
	cmd := exec.Command("go", "list", "-m", "-f", "{{if not .Main}}{{if not .Indirect}}{{.Path}}\n{{end}}{{end}}", "all")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list direct modules failed: %v\n%s", err, string(out))
	}

	approved := map[string]bool{
		"github.com/panjf2000/gnet/v2": true,
		"github.com/gorilla/websocket": true,
		"github.com/quic-go/quic-go":   true,
		"golang.org/x/crypto":          true,
	}

	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		mod := strings.TrimSpace(line)
		if mod == "" {
			continue
		}
		if !approved[mod] {
			t.Errorf("unapproved direct dependency in root go.mod: %q", mod)
		}
	}
}

// TestArchitecture_CorePackagesNeverImportServerOrGnet enforces that low-level domain packages
// (protocol, trie, session, store) remain decoupled from pkg/server and gnet/v2.
func TestArchitecture_CorePackagesNeverImportServerOrGnet(t *testing.T) {
	pkgs := []string{
		"github.com/kannon007/AirMQ/pkg/protocol",
		"github.com/kannon007/AirMQ/pkg/trie",
		"github.com/kannon007/AirMQ/pkg/session",
		"github.com/kannon007/AirMQ/pkg/store",
	}
	forbidden := []string{
		"github.com/kannon007/AirMQ/pkg/server",
		"github.com/panjf2000/gnet/v2",
	}

	for _, pkg := range pkgs {
		cmd := exec.Command("go", "list", "-f", "{{range .Deps}}{{.}}\n{{end}}", pkg)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list deps for %s failed: %v\n%s", pkg, err, string(out))
		}
		deps := string(out)
		for _, bad := range forbidden {
			if strings.Contains(deps, bad) {
				t.Errorf("package %s must NOT depend on %q", pkg, bad)
			}
		}
	}
}

// TestArchitecture_ServerGoNoDirectGnetImport verifies pkg/server/server.go stays transport-agnostic
// by checking its AST imports directly via go/parser.
func TestArchitecture_ServerGoNoDirectGnetImport(t *testing.T) {
	serverFile := filepath.Join("..", "pkg", "server", "server.go")
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, serverFile, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("failed to parse %s: %v", serverFile, err)
	}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			t.Fatalf("failed to unquote import %s: %v", imp.Path.Value, err)
		}
		if strings.HasPrefix(path, "github.com/panjf2000/gnet/v2") {
			t.Errorf("pkg/server/server.go must NOT directly import %q", path)
		}
	}
}
