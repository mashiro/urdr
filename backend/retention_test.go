package backend_test

import (
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/backend"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// testRetention checks that the outcome retention set in the store options
// of the opener expires a command ID, while an App opened without it keeps
// the ID. App options carry no retention.
func testRetention(t *testing.T, open func(retention time.Duration) backend.Opener, retention, wait time.Duration) {
	t.Helper()
	execute := func(retention time.Duration) func() uint64 {
		app, err := open(retention).Open(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		closeOnCleanup(t, app)
		stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
		add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		id := urdr.NewID()
		req := load.AddItemRequest_builder{CartId: id, CommandId: id, Sku: "sku", Quantity: 2}.Build()
		return func() uint64 {
			result, err := add.Execute(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			return result.Version
		}
	}
	keep, expire := execute(0), execute(retention)
	if keep() != 1 || expire() != 1 || keep() != 1 || expire() != 1 {
		t.Fatal("expected immediate deduplication")
	}
	select {
	case <-time.After(wait):
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if got := expire(); got != 2 {
		t.Fatalf("expired outcome returned version %d, want 2", got)
	}
	if got := keep(); got != 1 {
		t.Fatalf("outcome without retention returned version %d, want 1", got)
	}
}

func TestPostgresRetention(t *testing.T) {
	t.Parallel()
	url := postgrestest.URL(t)
	testRetention(t, func(retention time.Duration) backend.Opener {
		var options []postgres.Option
		if retention > 0 {
			options = append(options, postgres.WithOutcomeRetention(retention))
		}
		return backend.Postgres{StreamTypes: []string{"cart"}, ConnString: url, Options: options}
	}, 50*time.Millisecond, 11*time.Second)
}
