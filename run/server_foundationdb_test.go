package run_test

import (
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/run/foundationdb"
	fdb "github.com/mashiro/urdr/store/foundationdb"
)

func fdbURL(file, domain, source string, shards int) string {
	return "fdb://" + domain + "?source=" + source + "&shards=" + strconv.Itoa(shards) + "&cluster_file=" + url.QueryEscape(file)
}

func TestRunFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	domain, source := urdr.NewID(), urdr.NewID()
	raw := fdbURL(file, domain, source, 2)
	t.Setenv("DATABASE_URL", raw)
	exerciseRun(t, foundationdb.Driver{Options: []fdb.Option{fdb.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open)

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
		if cell, err := foundationdb.Open(t.Context(), u.String(), []string{"task"}); err == nil {
			_ = cell.Close()
			t.Fatalf("accepted incompatible binding %+v", binding)
		}
	}
}
