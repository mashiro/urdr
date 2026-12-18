//go:build fdb

package fdbcell

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

func TestPlacementRetry(t *testing.T) {
	const path = "/tmp/4500.cluster"
	g, err := Open(path, "placement", "placement", 2, "cart")
	if err != nil {
		t.Fatal(err)
	}
	layout, _, _ := binding(g.domain, g.source, g.types, g.shards)
	attempts := 0
	result, err := inspectPlacement(path, func(p probe) (any, error) {
		attempts++
		if attempts == 1 {
			// Inject not_committed and let FDB decide whether to retry.
			return nil, fmt.Errorf("read: %w", fdb.Error{Code: 1020})
		}
		return p.addresses(layout)
	})
	if err != nil || attempts != 2 {
		t.Fatal(attempts, err)
	}
	owners := result.([]string)
	if len(owners) != 1 || owners[0] != "127.0.0.1:4500" {
		t.Fatal(owners)
	}

	// No coordinator listens on this port in the isolated native fixture.
	offline := filepath.Join(t.TempDir(), "offline.cluster")
	if err := os.WriteFile(offline, []byte("offline:probe@127.0.0.1:4499\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err = inspectPlacement(offline, func(p probe) (any, error) { return p.addresses(layout) })
	var cause fdb.Error
	if !errors.As(err, &cause) || cause.Code != 1031 {
		t.Fatalf("expected transaction_timed_out, got %v", err)
	}
}
