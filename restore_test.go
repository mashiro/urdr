package urdr_test

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

// A wait must end when the query period does, although no subscriber passed.
func TestAwaitEndsWithTheTokensQueryPeriod(t *testing.T) {
	c := celltest.ShortTokens(urdrtest.NewCluster(), 200*time.Millisecond)
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	reactor := reacting.NewView(app, "never-runs", stream)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	request := func() *load.AddItemRequest {
		return load.AddItemRequest_builder{CartId: "cart", CommandId: "one", Sku: "tea", Quantity: 1}.Build()
	}
	first, err := add.Execute(t.Context(), request())
	if err != nil {
		t.Fatal(err)
	}
	err = reactor.Await(t.Context(), first.Token)
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !urdr.TokenExpired(err) || urdr.BeforeRestore(err) {
		t.Fatalf("Await = %v, want the end of the query period", err)
	}
	again, err := add.Execute(t.Context(), request())
	if err != nil || again.Version != 1 || again.Token != first.Token {
		t.Fatalf("the command sent again = %+v, %v; want its first result", again, err)
	}
	if err := reactor.Await(t.Context(), again.Token); !urdr.TokenExpired(err) {
		t.Fatalf("Await = %v after the command was sent again", err)
	}
}
