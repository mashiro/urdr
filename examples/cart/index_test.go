package cart

import (
	"testing"

	"github.com/mashiro/urdr"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
)

func TestReplayOverlapsLiveAdditions(t *testing.T) {
	idx := &skuIndex{seen: map[string]bool{}, counts: map[string]int64{}}
	add := func(position string, version uint64, n int32) urdr.Delivery[*cartv1.CartEvent] {
		return urdr.Delivery[*cartv1.CartEvent]{Envelope: urdr.Envelope[*cartv1.CartEvent]{
			ID: "cart", Version: version, Position: position,
			Event: cartv1.ItemAdded_builder{Sku: "book", Quantity: n}.CartEvent(),
		}}
	}
	early, late := add("a", 2, 3), add("b", 3, 4)
	for _, batch := range [][]urdr.Delivery[*cartv1.CartEvent]{{late}, {early, late}, {early}} {
		if err := idx.apply(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}
	if got := idx.counts["book"]; got != 7 {
		t.Fatalf("got %d, want 7", got)
	}
}
