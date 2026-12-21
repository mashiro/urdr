package cart_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// Generated constructors accept authorization options without custom RPC
// wrappers. Real applications look up permissions for the authenticated
// actor; this example uses one fixed owner.
func TestGeneratedCommandChecksAuthorizationOnReplay(t *testing.T) {
	t.Parallel()
	app := urdr.New(postgrestest.Open(t, "cart"))
	carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
	add := cartv1.NewCartServiceAddItemCommand(carts, cart.Cart.AddItem,
		urdr.WithAuthorization(func(ctx context.Context, _ *cartv1.AddItemRequest) *connect.Error {
			if urdr.ActorFrom(ctx) != "owner" {
				return connect.NewError(connect.CodePermissionDenied, "not the owner")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := cartv1.AddItemRequest_builder{CartId: "1", Sku: "apple", Quantity: 1, CommandId: "add-apple"}.Build()
	if _, err := add.Execute(urdr.WithActor(t.Context(), "owner"), req); err != nil {
		t.Fatal(err)
	}
	if _, err := add.Execute(urdr.WithActor(t.Context(), "other"), req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("replay = %v", err)
	}
}

func TestAuthorizationPrecedesExpectedVersion(t *testing.T) {
	t.Parallel()
	app := urdr.New(postgrestest.Open(t, "cart"))
	carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
	remove := cartv1.NewCartServiceRemoveItemCommand(carts, cart.Cart.RemoveItem,
		urdr.WithAuthorization(func(ctx context.Context, _ *cartv1.RemoveItemRequest) *connect.Error {
			if urdr.ActorFrom(ctx) != "owner" {
				return connect.NewError(connect.CodePermissionDenied, "not the owner")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := cartv1.RemoveItemRequest_builder{CartId: "1", Sku: "apple", ExpectedVersion: 99}.Build()
	if _, err := remove.Execute(t.Context(), req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("without access: %v, want permission_denied", err)
	}
	if _, err := remove.Execute(urdr.WithActor(t.Context(), "owner"), req); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("with access: %v, want aborted", err)
	}
}
