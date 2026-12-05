package main

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

// The urdr command links no database driver, nor urdr's adapters, Redis
// or a broker's client: it calls an application's AdminService, so that a new adapter
// does not grow it.
func TestTheCommandLinksNoDatabaseDriver(t *testing.T) {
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
		"database/sql",
		"github.com/jackc/pgx",
		"modernc.org/sqlite",
		"github.com/go-sql-driver/mysql",
		"github.com/redis/go-redis",
		"github.com/twmb/franz-go",
		urdrModule + "/store/postgres",
		urdrModule + "/store/sqlite",
		urdrModule + "/store/mysql",
		urdrModule + "/store/sqlstore",
		urdrModule + "/coord/redis",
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
