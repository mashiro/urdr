package store_test

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

func TestPositionKeepsSourceAndEpoch(t *testing.T) {
	want := store.Position{Source: "orders/eu", Epoch: "first", Local: "3:42"}
	if got, err := store.ParsePosition(want.String()); err != nil || got != want {
		t.Fatalf("position = %+v, %v", got, err)
	}
	other := want
	other.Epoch = "second"
	if other.String() == want.String() {
		t.Fatal("two epochs share a position")
	}
	for _, bad := range []string{"3:42", "s1.YQ.YQ", "e1..YQ.YQ", "e1.YQ..YQ", "e1.YQ.YQ.", "e1.YQ.YQ.!!!", "e1.YQ.YQ.YQ\n", "e1.YR.YQ.YQ", want.String() + ".YQ"} {
		if got, err := store.ParsePosition(bad); err == nil {
			t.Errorf("accepted %q as %+v", bad, got)
		}
	}
	if got, err := store.ParsePosition(""); err != nil || got != (store.Position{}) || got.String() != "" {
		t.Fatalf("empty position: %+v %v", got, err)
	}
}

func TestEpochNames(t *testing.T) {
	a, b := store.NewEpoch(), store.NewEpoch()
	if a == b || !store.ValidEpoch(a) || !store.ValidEpoch(b) {
		t.Fatal(a, b)
	}
	for _, bad := range []string{"", "2", "2026-12-24", a[1:], a + "A", "ABCDEFGHIJKL1"} {
		if store.ValidEpoch(bad) {
			t.Errorf("accepted the epoch %q", bad)
		}
	}
}
