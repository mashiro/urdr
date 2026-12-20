//go:build fdb

package backend_test

import (
	"os"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
)

func TestFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	id := urdr.NewID()
	cfg := backend.FoundationDB{ClusterFile: file, Domain: id, Source: id, Shards: 2, StreamTypes: []string{"task"}}
	exercise(t, cfg.Open)
	cfg.Shards++
	app, closeDB, err := cfg.Open(t.Context())
	if err == nil || app != nil || closeDB != nil {
		t.Fatal("expected only a binding error")
	}
}
