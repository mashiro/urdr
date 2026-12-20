//go:build fdb

package backend_test

import (
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestFoundationDBRetention(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires a disposable FoundationDB cluster")
	}
	open := func(options ...foundationdb.Option) func() uint64 {
		id := urdr.NewID()
		cfg := backend.FoundationDB{ClusterFile: file, Domain: id, Source: id, Shards: 2, StreamTypes: []string{"cart"}, Options: options}
		app, closeDB, err := cfg.Open(t.Context(), urdr.WithCommandIDRetention(10*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(closeDB)
		stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
		add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
		req := load.AddItemRequest_builder{CartId: id, CommandId: "once", Sku: "sku", Quantity: 2}.Build()
		return func() uint64 {
			result, err := add.Execute(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			return result.Version
		}
	}
	keep := open()
	expire := open(foundationdb.WithOutcomeRetention(10 * time.Second))
	if keep() != 1 || expire() != 1 || keep() != 1 || expire() != 1 {
		t.Fatal("expected immediate deduplication")
	}
	// Expiry uses the real database client's wall clock, with a ten-second minimum.
	select {
	case <-time.After(11 * time.Second):
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if got := expire(); got != 2 {
		t.Fatalf("expired outcome returned version %d, want 2", got)
	}
	if got := keep(); got != 1 {
		t.Fatalf("App retention changed FoundationDB version to %d", got)
	}
}
