package urdrtest_test

import (
	"fmt"
	"runtime"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/examples/cart"
	cartv1 "github.com/mashiro/urdr/examples/cart/gen/cart/v1"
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

func added(quantity int32) *cartv1.CartEvent {
	return cartv1.CartEvent_builder{ItemAdded: cartv1.ItemAdded_builder{Sku: "apple", Quantity: quantity}.Build()}.Build()
}

func TestThenReportsOtherEvents(t *testing.T) {
	got := failures(t, func(tb testing.TB) {
		urdrtest.Decide(tb, cart.Cart.AddItem, nil, add(2)).Then(added(3))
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
