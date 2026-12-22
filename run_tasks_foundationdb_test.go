package urdr_test

import (
	"os"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/store/foundationdb"
)

func TestFoundationDB(t *testing.T) {
	file := os.Getenv("URDR_TEST_FDB_CLUSTER_FILE")
	if file == "" {
		t.Skip("set URDR_TEST_FDB_CLUSTER_FILE to a disposable cluster file")
	}
	id := urdr.NewID()
	open := foundationdb.Driver{Options: []foundationdb.Option{foundationdb.WithOutcomeRetention(7 * 24 * time.Hour)}}.Open
	exercise(t, open, fdbURL(file, id, id, 2))
	cell, err := open(t.Context(), fdbURL(file, id, id, 3))
	if err == nil || cell != nil {
		t.Fatal("expected only a binding error")
	}
}
