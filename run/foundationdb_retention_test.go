package run_test

import (
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	fdb "github.com/mashiro/urdr/run/foundationdb"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestFoundationDBRetention(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires a disposable FoundationDB cluster")
	}
	// Expiry uses the client's wall clock, with a ten-second minimum.
	testRetention(t, func(retention time.Duration) (urdr.Cell, error) {
		var options []foundationdb.Option
		if retention > 0 {
			options = append(options, foundationdb.WithOutcomeRetention(retention))
		}
		id := urdr.NewID()
		return fdb.Driver{Options: options}.Open(t.Context(), fdbURL(file, id, id, 2), []string{"cart"})
	}, 10*time.Second, 11*time.Second)
}
