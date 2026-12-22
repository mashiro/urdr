package foundationdb_test

import (
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/testutil/opentest"
	"github.com/mashiro/urdr/store/foundationdb"
)

func fdbURL(file, domain, source string, shards int) string {
	return "fdb://" + domain + "?source=" + source + "&shards=" + strconv.Itoa(shards) + "&cluster_file=" + url.QueryEscape(file)
}

func TestOpenRunsTasks(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	domain, source := urdr.NewID(), urdr.NewID()
	raw := fdbURL(file, domain, source, 2)
	opentest.Tasks(t, foundationdb.Driver{Options: []foundationdb.Option{foundationdb.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open, raw)

	// The URL must preserve the binding, including a source distinct from the domain.
	for _, binding := range []struct{ source, shards string }{{source, "3"}, {domain, "2"}} {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		q.Set("source", binding.source)
		q.Set("shards", binding.shards)
		u.RawQuery = q.Encode()
		if cell, err := foundationdb.Open(t.Context(), u.String()); err == nil {
			_ = cell.Close()
			t.Fatalf("accepted incompatible binding %+v", binding)
		}
	}
}

func TestOpenKeepsOutcomeRetention(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("requires a disposable FoundationDB cluster")
	}
	// Expiry uses the client's wall clock, with a ten-second minimum.
	opentest.Retention(t, func(retention time.Duration) (urdr.Cell, error) {
		var options []foundationdb.Option
		if retention > 0 {
			options = append(options, foundationdb.WithOutcomeRetention(retention))
		}
		id := urdr.NewID()
		return foundationdb.Driver{Options: options}.Open(t.Context(), fdbURL(file, id, id, 2))
	}, 10*time.Second, 11*time.Second)
}
