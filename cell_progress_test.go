package urdr_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/urdrtest"
)

func preloadGrant(t *testing.T, c urdr.Cell, count int, handle func(context.Context, urdr.Delivery[*load.CartEvent]) error) (*urdr.Reactor, []string) {
	t.Helper()
	ctx := t.Context()
	app := urdr.New(c)
	stream := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
	add := load.NewLoadServiceAddItemCommand(stream, loadcart.State.Add)
	r := urdr.NewReactor(app, "prefix", urdr.WithWorkers(1))
	urdr.Observe(r, stream, handle)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var tokens []string
	for i := range count {
		out, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: "cart", CommandId: strconv.Itoa(i), Sku: "tea", Quantity: 1}.Build())
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, out.Token)
	}
	urdrtest.Run(t, app)
	return r, tokens
}

func cellRetryPrefix(t *testing.T, c urdr.Cell) {
	var first, failed atomic.Int32
	var ready atomic.Bool
	times := make(chan time.Time, 3)
	r, tokens := preloadGrant(t, c, 2, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
		if d.Version == 1 {
			first.Add(1)
			return nil
		}
		if ready.Load() {
			return nil
		}
		if failed.Add(1) <= 3 {
			times <- time.Now()
		}
		return connect.NewError(connect.CodeAborted, "retry later")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var start time.Time
	for range 3 {
		select {
		case at := <-times:
			if !start.IsZero() && at.Sub(start) < 90*time.Millisecond {
				t.Errorf("handler retried in %v", at.Sub(start))
			}
			start = at
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := r.Await(ctx, tokens[0]); err != nil {
		t.Error("completed prefix blocked", err)
	}
	ready.Store(true)
	if err := r.Await(ctx, tokens[1]); err != nil {
		t.Fatal(err)
	}
	if n := first.Load(); n != 1 {
		t.Errorf("first delivered %d times", n)
	}
}

func TestSlowGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slowGrant(t, urdrtest.NewCluster("cart"), time.Minute)
	})
}

func slowGrant(t *testing.T, c urdr.Cell, delay time.Duration) {
	var calls atomic.Int32
	r, tokens := preloadGrant(t, c, 7, func(ctx context.Context, d urdr.Delivery[*load.CartEvent]) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
			if n := calls.Add(1); uint64(n) != d.Version {
				t.Errorf("call %d got version %d", n, d.Version)
			}
			return nil
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*delay+2*time.Second)
	defer cancel()
	if err := r.Await(ctx, tokens[6]); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 7 {
		t.Fatal("missing events", calls.Load())
	}
}

type shortGrant struct {
	urdr.Cell
	partial atomic.Int32
}

func (c *shortGrant) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, err := c.Cell.PullDelivery(ctx, r)
	if g := d.GetGrant(); g.GetGrantId() != "" {
		g.SetMaxAgeMillis(200)
	}
	return d, err
}
func (c *shortGrant) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if r.GetThroughPosition() != "" {
		c.partial.Add(1)
	}
	return c.Cell.Ack(ctx, r)
}
func cellShortGrant(t *testing.T, c urdr.Cell) {
	g := &shortGrant{Cell: c}
	slowGrant(t, g, 45*time.Millisecond)
	if g.partial.Load() == 0 {
		t.Fatal("no prefix acknowledged before the renewal limit")
	}
}

func cellPrefixBounds(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	add := func(id string, after uint64) string {
		out, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "bounds", Command: "add", CommandId: id, ExpectedVersion: after, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.GetToken()
	}
	first := add("1", 0)
	next := add("2", 1)
	if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "bounds"}.Build()); err != nil {
		t.Fatal(err)
	}
	pull := func() *v.PullResponse {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "bounds"}.Build())
		if err != nil || len(d.GetGrant().GetRecords()) != 2 {
			t.Fatal("unexpected grant", d, err)
		}
		return d.GetGrant()
	}
	g := pull()
	outside := add("3", 2)
	ack := func(through string) error {
		_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "bounds", GrantId: g.GetGrantId(), ThroughPosition: through}.Build())
		return err
	}
	if err := ack(outside); err == nil {
		t.Fatal("ack past grant end")
	}
	if err := ack(first); err != nil {
		t.Fatal(err)
	}
	if err := ack(next); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal("accepted old grant", err)
	}
	g = pull()
	if g.GetRecords()[0].GetPosition() != next {
		t.Fatal("lost suffix")
	}
	if err := ack(first); err == nil {
		t.Fatal("ack before start")
	}
	if err := ack(""); err != nil {
		t.Fatal(err)
	}
}

// A slow external call can take a fixed amount of time even when the
// caller cancels it. Each call fits, but three do not fit in one grant.
func TestSlowUninterruptibleGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		r, tokens := preloadGrant(t, urdrtest.NewCluster("cart"), 3, func(_ context.Context, d urdr.Delivery[*load.CartEvent]) error {
			time.Sleep(2 * time.Minute)
			calls.Add(1)
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
		defer cancel()
		if err := r.Await(ctx, tokens[2]); err != nil || calls.Load() != 3 {
			t.Fatal(calls.Load(), err)
		}
	})
}
