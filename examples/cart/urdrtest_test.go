package cart_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// recorder records a test's failures instead of failing.
type recorder struct {
	testing.TB
	failures []string
}

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}
func (r *recorder) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

// failures runs fn with a recorder and returns its failures.
func failures(t *testing.T, fn func(tb testing.TB)) []string {
	r := &recorder{TB: t}
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn(r)
	}()
	<-done
	return r.failures
}

func add(quantity int32) *cartv1.AddItemRequest {
	return cartv1.AddItemRequest_builder{CartId: "1", Sku: "apple", Quantity: quantity}.Build()
}

// remove is rejected on an empty cart.
func remove() *cartv1.RemoveItemRequest {
	return cartv1.RemoveItemRequest_builder{CartId: "1", Sku: "apple"}.Build()
}

func TestThenReportsOtherEvents(t *testing.T) {
	got := failures(t, func(tb testing.TB) {
		urdrtest.Decide(tb, cart.Cart.AddItem, nil, add(2)).Then(added("apple", 3))
	})
	if len(got) != 1 {
		t.Errorf("failures = %v, want one for the quantity", got)
	}
}

func TestThenReportsARejection(t *testing.T) {
	got := failures(t, func(tb testing.TB) {
		urdrtest.Decide(tb, cart.Cart.RemoveItem, nil, remove()).Then()
	})
	if len(got) != 1 {
		t.Errorf("failures = %v, want the rejection", got)
	}
}

func TestThenRejectedReportsAnotherCodeOrAnAcceptance(t *testing.T) {
	got := failures(t, func(tb testing.TB) {
		urdrtest.Decide(tb, cart.Cart.RemoveItem, nil, remove()).ThenRejected(connect.CodeInvalidArgument)
	})
	if len(got) != 1 {
		t.Errorf("failures = %v, want one for the code", got)
	}
	got = failures(t, func(tb testing.TB) {
		urdrtest.Decide(tb, cart.Cart.AddItem, nil, add(1)).ThenRejected(connect.CodeInvalidArgument)
	})
	if len(got) != 1 {
		t.Errorf("failures = %v, want one for the acceptance", got)
	}
}

// An event a command could not store fails as it would at runtime.
func TestDecideRefusesAnEventWithNoEventSet(t *testing.T) {
	d := urdrtest.Decide(t, func(cart.Cart, context.Context, *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
		return []*cartv1.CartEvent{cartv1.CartEvent_builder{}.Build()}, nil
	}, nil, add(1))
	if d.Err == nil || d.Err.Code() != connect.CodeInternal {
		t.Errorf("Err = %v, want Internal", d.Err)
	}
}

// Upcast gives given events in an older shape the state they build at
// runtime.
func TestDecideUpcastsTheGivenEvents(t *testing.T) {
	doubled := urdrtest.Upcast(func(e *cartv1.CartEvent) *cartv1.CartEvent {
		if a := e.GetItemAdded(); a != nil {
			return added("apple", a.GetQuantity()*2)
		}
		return e
	})
	d := urdrtest.Decide(t, cart.Cart.AddItem, []*cartv1.CartEvent{added("apple", 1)}, add(1), doubled)
	if got := d.State.Lines["apple"]; got != 4 {
		t.Errorf("apple = %d, want 2 (the given one, upcast) + 2 (the decided one, upcast)", got)
	}
}

// WithActor runs the handler as a request's actor.
func TestDecideRunsAsTheActor(t *testing.T) {
	t.Parallel()
	ownerOnly := func(c cart.Cart, ctx context.Context, cmd *cartv1.AddItemRequest) ([]*cartv1.CartEvent, error) {
		if urdr.ActorFrom(ctx) != "alice" {
			return nil, connect.Errorf(connect.CodePermissionDenied, "not alice")
		}
		return c.AddItem(ctx, cmd)
	}
	req := cartv1.AddItemRequest_builder{CartId: "1", Sku: "apple", Quantity: 1}.Build()
	urdrtest.Decide(t, ownerOnly, nil, req, urdrtest.WithActor("alice")).
		Then(cartv1.ItemAdded_builder{Sku: "apple", Quantity: 1}.CartEvent())
	urdrtest.Decide(t, ownerOnly, nil, req).ThenRejected(connect.CodePermissionDenied)
}

// A cart index can consume events without knowing how urdr stores them.
func TestObserveCartWithoutADatabase(t *testing.T) {
	t.Parallel()
	app := urdr.New(nil)
	carts := urdr.NewStream[cart.Cart, *cartv1.CartEvent](app, "cart")
	index := urdr.NewReactor(app, "cart-index")
	items := map[string]int32{}
	urdr.Observe(index, carts, func(_ context.Context, d urdr.Delivery[*cartv1.CartEvent]) error {
		if item := d.Event.GetItemAdded(); item != nil {
			items[d.Position] = item.GetQuantity()
		}
		return nil
	})
	event := urdr.Envelope[*cartv1.CartEvent]{ID: "1", Version: 1, Event: added("apple", 2)}.WithKey(store.EventKey{Shard: 1, Seq: 1})
	for range 2 {
		if got := urdrtest.React(t, index, carts, event); got.Err != nil {
			t.Fatal(got.Err)
		}
	}
	if len(items) != 1 || items[store.ScopePosition("urdrtest", "1:1")] != 2 {
		t.Fatalf("indexed items = %v", items)
	}
}
