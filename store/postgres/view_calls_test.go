package postgres_test

import (
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
)

func TestGetViewChecksTheActiveVersionWithTheRow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, calls := tracedStore(t)
	other := postgres.New(s.Pool())
	for _, v := range []int64{1, 2} {
		if _, err := other.EnsureViews(ctx, []store.ViewSpec{{Name: "totals", Version: v}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Pool().Exec(ctx, `INSERT INTO urdr_view_totals_v1 VALUES ('a','old');
		INSERT INTO urdr_view_totals_v2 VALUES ('a','new'),('b','')`); err != nil {
		t.Fatal(err)
	}
	read := func(key, want string, exists bool, maxCalls int64) {
		t.Helper()
		calls.calls.Store(0)
		data, ok, err := s.GetView(ctx, "totals", 0, key)
		if err != nil || ok != exists || string(data) != want {
			t.Fatalf("GetView(%q) = %q, %v, %v, want %q, %v", key, data, ok, err, want, exists)
		}
		if n := calls.calls.Load(); n > maxCalls {
			t.Errorf("GetView(%q) used %d calls, want at most %d", key, n, maxCalls)
		}
	}
	read("a", "old", true, 2)
	read("b", "", false, 1)
	// A reader that misses the switch must still find the active table
	// after an operator removes the old one.
	idle := postgres.New(s.Pool())
	if _, _, err := idle.GetView(ctx, "totals", 0, "a"); err != nil {
		t.Fatal(err)
	}
	if err := other.ActivateView(ctx, "totals", 2); err != nil {
		t.Fatal(err)
	}
	read("a", "new", true, 2)
	read("b", "", true, 1)
	read("a", "new", true, 1)

	if _, err := s.Pool().Exec(ctx, `DROP TABLE urdr_view_totals_v1`); err != nil {
		t.Fatal(err)
	}
	data, ok, err := idle.GetView(ctx, "totals", 0, "a")
	if err != nil || !ok || string(data) != "new" {
		t.Fatalf("GetView after dropping v1 = %q, %v, %v", data, ok, err)
	}
}
