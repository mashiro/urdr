package main

import (
	"context"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

func TestOptimisticAdd(t *testing.T) {
	g := &lostReply{service: openService()}
	g.lost.Store(true)
	srv := httptest.NewServer(gatewayMux(g))
	defer srv.Close()
	type actor struct {
		run    func(string, int32) (urdr.Result[cart], error)
		latest func(uint64)
	}
	open := func() actor {
		app := urdr.Connect(srv.URL, srv.Client())
		stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
		cmd := load.NewLoadServiceAddItemCommand(stream, cart.add)
		ctx := context.WithValue(t.Context(), optin.Add{}, cmd)
		return actor{func(key string, q int32) (urdr.Result[cart], error) {
			return cmd.Execute(ctx, load.AddItemRequest_builder{CartId: "optimistic", CommandId: key, Sku: "x", Quantity: q}.Build())
		}, func(n uint64) {
			state, v, err := stream.StateAt(ctx, "optimistic", 0)
			if err != nil || v != n || state.items != int32(n) {
				t.Fatal(state, v, err)
			}
		}}
	}
	check := func(r urdr.Result[cart], err error, n uint64) string {
		t.Helper()
		if err != nil || r.Version != n || r.State.lines["x"] != int32(n) || r.Token == "" {
			t.Fatal(r, err, n)
		}
		return r.Token
	}
	add := func(a actor, key string, n uint64) string {
		t.Helper()
		r, err := a.run(key, 1)
		return check(r, err, n)
	}
	counts := func(l, h, c int64) {
		t.Helper()
		if g.lookups.Load() != l || g.history.Load() != h || g.commits.Load() != c {
			t.Fatalf("lookup/history/commit %d/%d/%d want %d/%d/%d", g.lookups.Load(), g.history.Load(), g.commits.Load(), l, h, c)
		}
	}
	a, b := open(), open()
	first := add(a, "first", 1)
	counts(1, 0, 1)
	a.latest(1)
	add(a, "second", 2)
	counts(1, 1, 2)
	b.latest(2)
	add(b, "other", 3)
	add(a, "stale", 4)
	counts(2, 2, 5)
	if add(a, "first", 1) != first {
		t.Fatal("token changed")
	}
	if _, err := a.run("first", 2); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	counts(2, 3, 7)
	a.latest(4)
	g.lost.Store(false)
	lost := add(a, "lost", 5)
	counts(3, 5, 8)
	restarted := open()
	if add(restarted, "lost", 5) != lost {
		t.Fatal("lost token")
	}
	counts(4, 6, 8)
	a.latest(5)
	b.latest(5)
	type result struct {
		r   urdr.Result[cart]
		err error
	}
	done := make(chan result, 2)
	for _, writer := range []actor{a, b} {
		go func() { r, err := writer.run("same", 1); done <- result{r, err} }()
	}
	x, y := <-done, <-done
	if check(x.r, x.err, 6) != check(y.r, y.err, 6) {
		t.Fatal("concurrent token")
	}
	a.latest(6)
	b.latest(6)
	for _, writer := range []actor{a, b} {
		go func() { r, err := writer.run(urdr.NewID(), 1); done <- result{r, err} }()
	}
	x, y = <-done, <-done
	if x.r.Version > y.r.Version {
		x, y = y, x
	}
	check(x.r, x.err, 7)
	check(y.r, y.err, 8)
	restarted.latest(8)
	if g.events.Load() != 8 {
		t.Fatal(g.events.Load())
	}
}

// TestOptimisticLimits exercises cases outside the serial workload.
func TestOptimisticLimits(t *testing.T) {
	g := &lostReply{service: openService()}
	g.lost.Store(true)
	srv := httptest.NewServer(gatewayMux(g))
	defer srv.Close()
	ctx := t.Context()
	stream := func(opts ...urdr.Option) *urdr.Stream[cart, *load.CartEvent] {
		return urdr.NewStream[cart, *load.CartEvent](urdr.Connect(srv.URL, srv.Client(), opts...), "cart")
	}
	request := func(key string) *load.AddItemRequest {
		return load.AddItemRequest_builder{CartId: "limits", CommandId: key, Sku: "x", Quantity: 1}.Build()
	}
	base := stream()
	plain := load.NewLoadServiceAddItemCommand(base, cart.add)
	if _, err := plain.Execute(ctx, request("first")); err != nil {
		t.Fatal(err)
	}
	warm := func(s *urdr.Stream[cart, *load.CartEvent]) {
		if _, v, err := s.StateAt(ctx, "limits", 0); err != nil || v != 1 {
			t.Fatal(v, err)
		}
	}
	limited := stream(urdr.WithMaxAttempts(1))
	warm(limited)
	cmd := load.NewLoadServiceAddItemCommand(limited, cart.add)
	opt := context.WithValue(ctx, optin.Add{}, cmd)
	canceled, cancel := context.WithCancel(opt)
	cancel()
	if _, err := cmd.Execute(canceled, request("cancel")); err == nil {
		t.Fatal("ignored cancellation")
	}
	if g.lookups.Load() != 1 || g.commits.Load() != 1 {
		t.Fatal("unexpected RPC")
	}
	guarded := stream()
	warm(guarded)
	expected := load.NewLoadServiceAddItemCommand(guarded, cart.add, urdr.WithExpectedVersion(func(*load.AddItemRequest) uint64 { return 99 }))
	if _, err := expected.Execute(context.WithValue(ctx, optin.Add{}, expected), request("wrong")); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if g.lookups.Load() != 2 || g.commits.Load() != 1 {
		t.Fatal("skipped expected version")
	}
	external := stream()
	warm(external)
	loads := 0
	loader := load.NewLoadServiceAddItemCommandWith(external, func(context.Context, *load.AddItemRequest) (int, error) {
		loads++
		return 1, nil
	}, func(c cart, ctx context.Context, r *load.AddItemRequest, _ int) ([]*load.CartEvent, error) {
		return c.add(ctx, r)
	})
	for range 2 {
		if _, err := loader.Execute(context.WithValue(ctx, optin.Add{}, loader), request("loaded")); err != nil {
			t.Fatal(err)
		}
	}
	if loads != 1 || g.lookups.Load() != 4 || g.commits.Load() != 2 {
		t.Fatal("loader order changed")
	}
	if _, err := cmd.Execute(opt, request("stale")); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if g.lookups.Load() != 4 || g.commits.Load() != 3 {
		t.Fatal("retry budget exceeded")
	}
}
