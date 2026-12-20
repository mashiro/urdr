//go:build fdb

package foundationdb_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/mashiro/urdr/store/foundationdb"
)

// An open error names the package and the domain and wraps the cause. The
// layout is checked before any database is contacted.
func TestOpenErrorNamesDomain(t *testing.T) {
	_, err := foundationdb.Open("/nonexistent.cluster", "work", "work-east-1", 0, "task")
	if err == nil || !strings.HasPrefix(err.Error(), `foundationdb: open domain "work": `) {
		t.Fatalf("Open error = %v", err)
	}
	if errors.Unwrap(err) == nil {
		t.Fatal("Open error does not wrap its cause")
	}
}
