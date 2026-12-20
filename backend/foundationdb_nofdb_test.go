//go:build !fdb

package backend_test

import (
	"errors"
	"testing"

	"github.com/mashiro/urdr/backend"
)

func TestFoundationDBWithoutTag(t *testing.T) {
	cfg := backend.FoundationDB{ClusterFile: "/etc/foundationdb/fdb.cluster", Domain: "work", Source: "work-east-1", Shards: 2, StreamTypes: []string{"task"}}
	if cell, err := cfg.OpenCell(t.Context()); !errors.Is(err, errors.ErrUnsupported) || cell != nil {
		t.Fatal(cell, err)
	}
	app, err := cfg.Open(t.Context())
	if !errors.Is(err, errors.ErrUnsupported) || app != nil {
		t.Fatalf("Open without the fdb tag = %v, %v; want errors.ErrUnsupported", app, err)
	}
}
