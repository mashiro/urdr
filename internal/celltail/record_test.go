package celltail_test

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/store"
)

func TestDecodeKeepsThePositions(t *testing.T) {
	pos := store.Position{Source: "cart", Epoch: "first", Shard: store.MaxShards - 1, Key: "any key"}.String()
	cause := store.Position{Source: "other", Epoch: "first", Shard: 7, Key: "\x00\xff"}.String()
	msg := v.ClusterRecord_builder{StreamType: "cart", Position: pos, CausedBy: cause}.Build()
	rec, err := celltail.Decode(msg)
	if err != nil || rec.Position != pos || rec.Source != "cart" || rec.Shard != store.MaxShards-1 || rec.Metadata.CausedBy != cause {
		t.Fatal(rec, err)
	}
	for _, bad := range []string{"7:19", "p2..eA", "invalid", pos[:len(pos)-1]} {
		msg.SetCausedBy(bad)
		if _, err := celltail.Decode(msg); err == nil {
			t.Error("accepted the cause", bad)
		}
		msg.SetCausedBy("")
		msg.SetPosition(bad)
		if _, err := celltail.Decode(msg); err == nil {
			t.Error("accepted the position", bad)
		}
		msg.SetPosition(pos)
	}
	msg.SetPosition("")
	if _, err := celltail.Decode(msg); err == nil {
		t.Error("accepted an event without a position")
	}
}
