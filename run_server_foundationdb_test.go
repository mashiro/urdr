package urdr_test

import (
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestRunFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	domain, source := urdr.NewID(), urdr.NewID()
	t.Setenv("DATABASE_URL", "fdb://"+domain+"?source="+source+"&shards=2&cluster_file="+url.QueryEscape(file))
	exerciseRun(t, foundationdb.Driver{Options: []foundationdb.Option{foundationdb.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open)
}
