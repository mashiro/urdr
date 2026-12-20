//go:build fdb

package backend_test

import (
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestFoundationDBRetention(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires a disposable FoundationDB cluster")
	}
	// Expiry uses the client's wall clock, with a ten-second minimum.
	testRetention(t, func(retention time.Duration) backend.OpenFunc {
		var options []foundationdb.Option
		if retention > 0 {
			options = append(options, foundationdb.WithOutcomeRetention(retention))
		}
		id := urdr.NewID()
		return backend.FoundationDB{ClusterFile: file, Domain: id, Source: id, Shards: 2, StreamTypes: []string{"cart"}, Options: options}.Open
	}, 10*time.Second, 11*time.Second)
}
