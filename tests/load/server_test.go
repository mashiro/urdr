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
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func TestLoadReads(t *testing.T) {
	t.Parallel()
	t.Run("embedded", func(t *testing.T) { testLoadReads(t, urdr.New(postgrestest.Open(t))) })
	t.Run("cell", func(t *testing.T) {
		c, err := postgres.NewCell(t.Context(), postgrestest.Pool(t), []string{"cart"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		testLoadReads(t, urdr.ConnectClient(c))
	})
}

func testLoadReads(t *testing.T, target *urdr.App) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	app, service, err := bindServer(ctx, target, postgrestest.Pool(t), 0)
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
	if _, _, err := newServer(ctx, postgrestest.Open(t), reports, 1); err != nil {
		t.Fatal(err)
	}
	s := &server{reports: reports}
	item := func(position string, quantity int32) urdr.Delivery[*loadv1.CartEvent] {
		e := loadv1.ItemAdded_builder{Sku: "apple", Quantity: quantity}.CartEvent()
		return urdr.Delivery[*loadv1.CartEvent]{Envelope: urdr.Envelope[*loadv1.CartEvent]{Position: position, Event: e}}
	}
	a, b, c := item("a", 2), item("b", 3), item("c", 7)
	if err := s.writeReports(ctx, [][]urdr.Delivery[*loadv1.CartEvent]{{a}, {a, b}}); err != nil {
		t.Fatal(err)
	}
	for _, batch := range [][]urdr.Delivery[*loadv1.CartEvent]{{a}, {b, c}, {a, b, c}} {
		if err := s.apply(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	var got int64
	if err := reports.QueryRow(ctx, "SELECT items FROM totals WHERE sku='apple'").Scan(&got); err != nil || got != 12 {
		t.Fatalf("apple total = %d, %v, want 12", got, err)
	}
}

func TestFailedReportBatchLeavesNoReceipts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	reports := postgrestest.Pool(t)
	if _, _, err := newServer(ctx, postgrestest.Open(t), reports, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := reports.Exec(ctx, "ALTER TABLE totals ADD CHECK (sku <> 'rejected')"); err != nil {
		t.Fatal(err)
	}
	s := &server{reports: reports}
	delivery := func(sku string) []urdr.Delivery[*loadv1.CartEvent] {
		event := loadv1.ItemAdded_builder{Sku: sku, Quantity: 3}.CartEvent()
		return []urdr.Delivery[*loadv1.CartEvent]{{Envelope: urdr.Envelope[*loadv1.CartEvent]{Position: sku, Event: event}}}
	}
	good, bad := delivery("accepted"), delivery("rejected")
	if err := s.writeReports(ctx, [][]urdr.Delivery[*loadv1.CartEvent]{good, bad}); err == nil {
		t.Fatal("batch succeeded despite rejected SKU")
	}
	var count int
	if err := reports.QueryRow(ctx, "SELECT count(*) FROM receipts").Scan(&count); err != nil || count != 0 {
		t.Fatalf("receipts = %d, %v", count, err)
	}
	if err := s.apply(ctx, good); err != nil {
		t.Fatal(err)
	}
	if err := reports.QueryRow(ctx, "SELECT items FROM totals WHERE sku='accepted'").Scan(&count); err != nil || count != 3 {
		t.Fatalf("items = %d, %v", count, err)
	}
}

func TestWriterSetting(t *testing.T) {
	for raw, want := range map[string]int{"": 0, "0": 0, "1": 1, "4": 4} {
		t.Setenv("REPORT_WRITERS", raw)
		if n, err := writerSetting("REPORT_WRITERS"); err != nil || n != want {
			t.Errorf("%q = %d, %v, want %d", raw, n, err, want)
		}
	}
	for _, raw := range []string{"-1", "many"} {
		t.Setenv("CHECKPOINT_WRITERS", raw)
		if _, err := writerSetting("CHECKPOINT_WRITERS"); err == nil {
			t.Errorf("accepted %q", raw)
		}
	}
}
