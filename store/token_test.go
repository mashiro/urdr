package store_test

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

func TestShardIsStable(t *testing.T) {
	ref := store.StreamRef{Type: "cart", ID: "42"}
	for _, shards := range []int{1, 64, 256, 1000, 100_000} {
		j := store.Shard(ref, shards)
		if j != store.Shard(ref, shards) || j < 0 || j >= shards {
			t.Errorf("Shard(%v, %d) = %d", ref, shards, j)
		}
	}
	past := false
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		past = past || store.Shard(store.StreamRef{Type: "cart", ID: id}, 1<<24) >= 1<<15
	}
	if !past {
		t.Error("no stream has a shard beyond 32767 of 16777216")
	}
}
