package core

import (
	"os/exec"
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
