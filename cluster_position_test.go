package urdr

import (
	"testing"

	"github.com/mashiro/urdr/internal/celltail"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestOpaqueCause(t *testing.T) {
	cause := store.ScopePosition("other", "v1\x07abcdefghijkl")
	msg := v.ClusterRecord_builder{StreamType: "cart", Position: store.ScopePosition("cart", "7:19"), CausedBy: cause}.Build()
	rec, err := celltail.Decode(msg)
	if err != nil || envelope(rec, msg).Metadata.CausedBy != cause {
		t.Fatal(rec, err)
	}
	for _, bad := range []string{"7:19", "s1..eA", "invalid"} {
		msg.SetCausedBy(bad)
		if _, err := celltail.Decode(msg); err == nil {
			t.Fatal("accepted invalid cause", bad)
		}
	}
}

func TestRemotePosition(t *testing.T) {
	pos := store.ScopePosition("cart", "v1\x07abcdefghijkl")
	rec, err := celltail.Record(pos)
	if err != nil || rec.Shard != 7 || rec.Seq != 0 || rec.RemotePosition != pos || rec.Source != "cart" {
		t.Fatal(rec, err)
	}
	if d := envelope(rec, new(v.ClusterRecord)); d.Position != pos {
		t.Fatal("lost opaque observer position", d.Position)
	}
	dense := store.ScopePosition("cart", "7:19")
	numeric, err := celltail.Record(dense)
	if err != nil || numeric.Source != "cart" || numeric.Seq != 19 || numeric.Shard != 7 {
		t.Fatal(numeric, err)
	}
	if d := envelope(numeric, new(v.ClusterRecord)); d.Position != dense {
		t.Fatal(d.Position)
	}
	for _, local := range []string{"", "v1\x07short", "v2\x07abcdefghijkl"} {
		if _, err := celltail.Record(store.ScopePosition("cart", local)); err == nil {
			t.Fatal("invalid", local)
		}
	}
}
