package foundationdb

import (
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

func TestFixedSendsAfterALostLane(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openCart("/tmp/4500.cluster", "fixed-lost", "fixed-lost")
	if err != nil {
		t.Fatal(err)
	}
	celltest.CheckFixedLostLane(t, g.client(), func(name string) {
		if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Clear(g.key(0, "lane", name))
			return nil, nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}
