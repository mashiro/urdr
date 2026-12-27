package urdrtest_test

import (
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/urdrtest"
)

// Another storage may have more shards and keys of another shape. Everything
// a Cell promises then holds too.
func TestCellWithKeysOfAnotherShape(t *testing.T) {
	t.Parallel()
	celltest.Run(t, func(t *testing.T) urdr.Cell {
		t.Helper()
		c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 300})
		c.UseSparseKeys()
		return c
	})
}
