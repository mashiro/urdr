package urdr

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestRemotePosition(t *testing.T) {
	pos := store.ScopePosition("cart", "v1\x07abcdefghijkl")
	rec, err := remoteRecord(pos)
	if err != nil || rec.Shard != 7 || rec.Seq != 0 || rec.RemotePosition != pos || rec.Source != "cart" {
		t.Fatal(rec, err)
	}
	if d := observedDelivery(rec.Source, rec, envelope(rec, new(v.ClusterRecord))); d.Position != pos || !d.Key().IsZero() {
		t.Fatal("lost opaque observer position", d.Position, d.Key())
	}
	dense := store.ScopePosition("cart", "7:19")
	numeric, err := remoteRecord(dense)
	if err != nil || numeric.Source != "cart" || numeric.Seq != 19 || numeric.Shard != 7 {
		t.Fatal(numeric, err)
	}
	if d := observedDelivery(numeric.Source, numeric, envelope(numeric, new(v.ClusterRecord))); d.Position != dense || d.Key().Seq != 19 {
		t.Fatal(d.Position, d.Key())
	}
	for _, local := range []string{"", "v1\x07short", "v2\x07abcdefghijkl"} {
		if _, err := remoteRecord(store.ScopePosition("cart", local)); err == nil {
			t.Fatal("invalid", local)
		}
	}
}
