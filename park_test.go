package urdr_test

import (
	"testing"
	"testing/synctest"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/urdrtest"
)

// Workers here also crash and answer after their lease, on a fake clock.
func TestRandomParkingWithCrashes(t *testing.T) {
	for seed := range uint64(1000) {
		synctest.Test(t, func(t *testing.T) {
			celltest.CheckRandomParking(t, urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1}), seed, true)
		})
	}
}
