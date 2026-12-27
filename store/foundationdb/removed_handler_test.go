package foundationdb

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
)

func TestARemovedHandlerFindsWhatItSent(t *testing.T) {
	fdbtest.RequireClusters(t)
	celltest.RunRemovedHandler(t, func(t *testing.T) celltest.ExpiringCell {
		name := rand.Text()
		g, err := openGatewayWithOptions("/tmp/4500.cluster", name, name, 2, WithOutcomeRetention(10*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		// Only the purge runs ahead, so that no grant ends.
		ahead, err := openGatewayWithOptions("/tmp/4500.cluster", name, name, 2, WithOutcomeRetention(10*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		clk := newTestClock(time.Now())
		ahead.setClock(clk.Now)
		return celltest.ExpiringCell{Cell: g.client(), Expire: func() {
			t.Helper()
			clk.Add(cellatomic.EffectRecheck + cellatomic.ClockSkew + time.Second)
			if _, err := ahead.PurgeExpiredOutcomes(t.Context(), 0); err != nil {
				t.Fatal(err)
			}
		}}
	})
}
