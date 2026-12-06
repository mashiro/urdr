package publish_test

import (
	"errors"
	"os/exec"
	"strings"
	"testing"
)

const urdrModule = "github.com/mashiro/urdr"

// The contracts and urdr itself, and the contracts' tests (storetest,
// coordtest, publishtest), link no broker's client, no Redis client and
// no database driver, nor the packages that do: an application gets
// those only with the implementations it imports, and an implementation
// outside urdr that runs the contract's tests gets none of urdr's.
func TestTheContractsLinkNoImplementation(t *testing.T) {
	t.Parallel()
	contracts := []string{urdrModule, urdrModule + "/store", urdrModule + "/coord", urdrModule + "/publish",
		urdrModule + "/store/storetest", urdrModule + "/coord/coordtest", urdrModule + "/publish/publishtest"}
	out, err := exec.CommandContext(t.Context(), "go", append([]string{"list", "-deps"}, contracts...)...).Output()
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			t.Fatalf("go list -deps: %v\n%s", err, ee.Stderr)
		}
		t.Fatalf("go list -deps: %v", err)
	}
	forbidden := []string{
		"github.com/twmb/franz-go",
		"github.com/redis/go-redis",
		"github.com/jackc/pgx",
		"modernc.org/sqlite",
		"github.com/go-sql-driver/mysql",
		urdrModule + "/store/postgres",
		urdrModule + "/store/sqlite",
		urdrModule + "/store/mysql",
		urdrModule + "/store/sql",
		urdrModule + "/coord/redis",
		urdrModule + "/publish/kafka",
		urdrModule + "/publish/redis",
	}
	for pkg := range strings.Lines(string(out)) {
		pkg = strings.TrimSpace(pkg)
		for _, f := range forbidden {
			if pkg == f || strings.HasPrefix(pkg, f+"/") {
				t.Errorf("a contract imports %s", pkg)
			}
		}
	}
}
