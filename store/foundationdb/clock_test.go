package foundationdb

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

func TestTimeMakesACellForget(t *testing.T) {
	fdbtest.RequireClusters(t)
	celltest.RunClock(t, func(t *testing.T, clock func() time.Time) celltest.Clocked {
		domain := "clock-" + t.Name()
		g, err := openGateway("/tmp/4500.cluster", domain, domain, 2)
		if err != nil {
			t.Fatal(err)
		}
		g.setClock(clock)
		return celltest.Clocked{Cell: g.client()}
	})
}
