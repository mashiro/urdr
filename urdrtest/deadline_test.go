package urdrtest_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestNothingIsDecidedAfterItExpired(t *testing.T) {
	t.Parallel()
	celltest.RunDeadline(t, func(_ *testing.T, clock func() time.Time) celltest.Deadline {
		c := urdrtest.NewCluster()
		c.SetClock(clock)
		return celltest.Deadline{Cell: c}
	})
}

func TestErasedProof(t *testing.T) {
	c := urdrtest.NewCluster()
	celltest.CheckErasedProof(t, c, c.ForgetOutcomes)
}

func TestARemovedHandlerFindsWhatItSent(t *testing.T) {
	t.Parallel()
	celltest.RunRemovedHandler(t, func(*testing.T) celltest.ExpiringCell {
		return celltest.ExpiringCell{Cell: urdrtest.NewCluster()}
	})
}
