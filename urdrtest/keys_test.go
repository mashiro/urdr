package urdrtest_test

import (
	"net/http/httptest"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	"github.com/mashiro/urdr/cluster"
	"github.com/mashiro/urdr/urdrtest"
)

// Another storage may have more shards and keys of another shape. Everything
// a Cell promises then holds in the process and through a client, which has
// no code of that storage.
func TestCellWithKeysOfAnotherShape(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"direct", "http"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			celltest.Run(t, func(t *testing.T) urdr.Cell {
				t.Helper()
				c := urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 300})
				c.UseSparseKeys()
				if mode == "direct" {
					return c
				}
				srv := httptest.NewServer(cluster.Handler(c))
				t.Cleanup(srv.Close)
				remote, err := urdr.Connect(t.Context(), srv.URL, srv.Client())
				if err != nil {
					t.Fatal(err)
				}
				return remote
			})
		})
	}
}
