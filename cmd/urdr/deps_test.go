package main

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// The operations CLI needs neither database drivers nor business types.
func TestTheCommandLinksOnlyClusterDependencies(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			t.Fatalf("go list -deps: %v\n%s", err, ee.Stderr)
		}
		t.Fatalf("go list -deps: %v", err)
	}
	forbidden := []string{
		"github.com/jackc/pgx", "github.com/apple/foundationdb",
		urdrModule + "/examples", urdrModule + "/internal/gen/urdrtest",
		"modernc.org/sqlite",
		"github.com/go-sql-driver/mysql",
		"github.com/redis/go-redis",
		"github.com/twmb/franz-go",

		urdrModule + "/publish/kafka",
		urdrModule + "/publish/redis",
	}
	for pkg := range strings.Lines(string(out)) {
		pkg = strings.TrimSpace(pkg)
		for _, f := range forbidden {
			if pkg == f || strings.HasPrefix(pkg, f+"/") {
				t.Errorf("the command imports %s", pkg)
			}
		}
	}
}
