// Package fdbtest guards tests that write to the two disposable local clusters.
package fdbtest

import (
	"os"
	"testing"
)

// RequireClusters limits fixed-domain tests to the isolated test environment.
func RequireClusters(t testing.TB) {
	t.Helper()
	if os.Getenv("URDR_TEST_FDB_CLUSTER_FILE") != "/tmp/4500.cluster" {
		t.Skip("requires fresh clusters on ports 4500 and 4501; run mise run test:cells foundationdb")
	}
}
