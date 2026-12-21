//go:build fdb

package main

import (
	"os"
	"testing"

	"github.com/mashiro/urdr"
)

func TestRunFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	t.Setenv("URDR_BACKEND", "foundationdb")
	t.Setenv("FDB_CLUSTER_FILE", file)
	t.Setenv("FDB_DOMAIN", urdr.NewID())
	exerciseRun(t)
}
