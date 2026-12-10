package store_test

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

func TestPositionsRejectOtherSources(t *testing.T) {
	token := store.ScopePosition("orders/eu", "3:42")
	if local, err := store.LocalPosition("orders/eu", token); err != nil || local != "3:42" {
		t.Fatalf("local=%q err=%v", local, err)
	}
	for _, bad := range []string{token, "3:42", "s1..", "s1.YQ.!!!"} {
		if _, err := store.LocalPosition("payments", bad); err == nil {
			t.Fatalf("accepted %q for another source", bad)
		}
	}
	if v, err := store.LocalPosition("any", ""); err != nil || v != "" {
		t.Fatalf("empty position: %q %v", v, err)
	}
}
