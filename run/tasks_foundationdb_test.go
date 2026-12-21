package run_test

import (
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	fdb "github.com/mashiro/urdr/run/foundationdb"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	id := urdr.NewID()
	open := fdb.Driver{Options: []foundationdb.Option{foundationdb.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open
	exercise(t, open, fdbURL(file, id, id, 2))
	cell, err := open(t.Context(), fdbURL(file, id, id, 3), []string{"task"})
	if err == nil || cell != nil {
		t.Fatal("expected only a binding error")
	}
}
