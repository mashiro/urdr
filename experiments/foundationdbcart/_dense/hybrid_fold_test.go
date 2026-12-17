//go:build densesystem && hybridfold

package main

import (
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestHybridStatePrefix(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, _ := pair(t, 1)
	server := httptest.NewServer(handler(g))
	defer server.Close()
	app := urdr.Connect(capacityClient(server.URL))
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	stream.SnapshotEvery(8, "test-v1")
	encoded, decoded := 0, 0
	stream.SnapshotWith(func(c cart) ([]byte, error) { encoded++; return json.Marshal(c) }, func(b []byte) (cart, error) { decoded++; var c cart; err := json.Unmarshal(b, &c); return c, err })
	local := load.NewLoadServiceAddItemCommand(stream, cart.add)
	remote := command(server.URL)
	for i := range 50 {
		cmd := local
		if i >= 12 && i < 28 {
			cmd = remote
		}
		out, err := cmd.Execute(t.Context(), item("x", strconv.Itoa(i), "sku"))
		if err != nil || out.State != cart(2*(i+1)) || out.Version != uint64(i+1) {
			t.Fatal(i, out, err)
		}
	}
	if encoded == 0 || decoded == 0 {
		t.Fatal("no state reuse", encoded, decoded)
	}
	prior := decoded
	replay, err := local.Execute(t.Context(), item("x", "9", "sku"))
	if err != nil || replay.Version != 10 || replay.State != 20 || decoded != prior {
		t.Fatal("pinned replay", replay, err, decoded, prior)
	}
}
