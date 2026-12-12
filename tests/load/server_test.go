package main

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/mashiro/urdr"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestLoadReads(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	app, service, err := newServer(ctx, postgrestest.Open(t), postgrestest.Pool(t))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(app.Handler(service))
	t.Cleanup(srv.Close)
	c := loadv1connect.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	add := func(command string, quantity int32) string {
		t.Helper()
		cart, err := c.CreateCart(ctx, &loadv1.CreateCartRequest{})
		if err != nil {
			t.Fatal(err)
		}
		id := cart.GetCartId()
		req := loadv1.AddItemRequest_builder{CartId: id, Sku: "apple", Quantity: quantity, CommandId: command}.Build()
		added, err := c.AddItem(ctx, req)
		if err != nil || added.GetToken() == "" {
			t.Fatalf("add = %v, %v", added, err)
		}
		if _, err := c.AddItem(ctx, req); err != nil {
			t.Fatal(err)
		}
		state, err := c.GetCart(ctx, loadv1.GetCartRequest_builder{CartId: id}.Build())
		if err != nil || state.GetLines()["apple"] != quantity {
			t.Fatalf("state = %v, %v", state, err)
		}
		totals, err := c.GetTotals(ctx, loadv1.GetTotalsRequest_builder{CartId: id}.Build())
		if err != nil || totals.GetItems() != quantity {
			t.Fatalf("summary = %v, %v", totals, err)
		}
		return added.GetToken()
	}
	read := func(after string, want int64) {
		t.Helper()
		totals, err := c.GetSkuTotals(ctx, loadv1.GetSkuTotalsRequest_builder{Sku: "apple", After: after}.Build())
		if err != nil || totals.GetItems() != want {
			t.Fatalf("aggregate = %v, %v, want %d", totals, err, want)
		}
	}
	first := add("one", 2)
	read("", 0)
	urdrtest.Run(t, app)
	read(first, 2)
	read(add("two", 3), 5)
	read("", 5)
}

func TestReportDeduplicatesAcrossBatchBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	reports := postgrestest.Pool(t)
	if _, _, err := newServer(ctx, postgrestest.Open(t), reports); err != nil {
		t.Fatal(err)
	}
	s := &server{reports: reports}
	item := func(position string, quantity int32) urdr.Delivery[*loadv1.CartEvent] {
		e := loadv1.ItemAdded_builder{Sku: "apple", Quantity: quantity}.CartEvent()
		return urdr.Delivery[*loadv1.CartEvent]{Position: position, Envelope: urdr.Envelope[*loadv1.CartEvent]{Event: e}}
	}
	a, b, c := item("a", 2), item("b", 3), item("c", 7)
	for _, batch := range [][]urdr.Delivery[*loadv1.CartEvent]{{a, b}, {a}, {b, c}, {a, b, c}} {
		if err := s.apply(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	var got int64
	if err := reports.QueryRow(ctx, "SELECT items FROM totals WHERE sku='apple'").Scan(&got); err != nil || got != 12 {
		t.Fatalf("apple total = %d, %v, want 12", got, err)
	}
}
