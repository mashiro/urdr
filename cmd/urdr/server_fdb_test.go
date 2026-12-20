//go:build fdb

package main

import (
	"crypto/rand"
	"os"
	"testing"

	"github.com/mashiro/urdr/backend"
)

func TestServerFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires URDR_TEST_FDB_CLUSTER_FILE")
	}
	id := rand.Text()
	cfg := backend.FoundationDB{ClusterFile: file, Domain: id, Source: id, StreamTypes: []string{"cart", "order"}, Shards: 4}
	testServerCell(t, cfg, cfg.StreamTypes)
}
