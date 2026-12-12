package main

import (
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/coalesce"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/store"
)

type cart struct {
	lines map[string]int32
	items int32
}

func (c cart) Apply(e *loadv1.CartEvent) cart {
	switch e.WhichEvent() {
	case loadv1.CartEvent_Created_case:
		c.lines = make(map[string]int32)
	case loadv1.CartEvent_ItemAdded_case:
		if c.lines == nil {
			c.lines = make(map[string]int32)
		}
		item := e.GetItemAdded()
		c.lines[item.GetSku()] += item.GetQuantity()
		c.items += item.GetQuantity()
	}
	return c
}

func (c cart) create(context.Context, *loadv1.CreateCartRequest) ([]*loadv1.CartEvent, error) {
	if c.lines != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "cart exists")
	}
	return urdr.Events(loadv1.Created_builder{}.CartEvent()), nil
}

func (cart) add(_ context.Context, req *loadv1.AddItemRequest) ([]*loadv1.CartEvent, error) {
	return urdr.Events(loadv1.ItemAdded_builder{Sku: req.GetSku(), Quantity: req.GetQuantity()}.CartEvent()), nil
}

func (c cart) get(context.Context, *loadv1.GetCartRequest) (*loadv1.GetCartResponse, error) {
	return loadv1.GetCartResponse_builder{Lines: c.lines}.Build(), nil
}

type server struct {
	loadv1.LoadServiceCommands
	loadv1.LoadServiceQueries
	carts   *urdr.Stream[cart, *loadv1.CartEvent]
	reports *pgxpool.Pool
}

func newServer(ctx context.Context, s store.Store, reports *pgxpool.Pool, reportWriters int, opts ...urdr.Option) (*urdr.App, urdr.HandlerOption, error) {
	return bindServer(ctx, urdr.New(s, opts...), reports, reportWriters)
}

func bindServer(ctx context.Context, app *urdr.App, reports *pgxpool.Pool, reportWriters int) (*urdr.App, urdr.HandlerOption, error) {
	carts := urdr.NewStream[cart, *loadv1.CartEvent](app, "cart")
	srv := &server{carts: carts, reports: reports}
	if _, err := reports.Exec(ctx, `CREATE TABLE IF NOT EXISTS receipts (position text PRIMARY KEY);
 CREATE TABLE IF NOT EXISTS totals (sku text PRIMARY KEY,items bigint NOT NULL)`); err != nil {
		return nil, nil, err
	}
	totals := urdr.NewReactor(app, "sku_index", urdr.WithWorkers(32))
	reportWriter := coalesce.New(5*time.Second, coalesce.Limits{
		Writers: reportWriters, MaxConns: reports.Stat().MaxConns(),
	}, srv.writeReports)
	urdr.ObserveBatch(totals, carts, func(ctx context.Context, batch []urdr.Delivery[*loadv1.CartEvent]) error {
		_, err := reportWriter.Do(ctx, "sku", batch)
		return err
	})
	srv.LoadServiceCommands = loadv1.BindLoadServiceCommands(
		loadv1.NewLoadServiceCreateCartCommand(carts, cart.create),
		loadv1.NewLoadServiceAddItemCommand(carts, cart.add),
	)
	srv.LoadServiceQueries = loadv1.BindLoadServiceQueries(
		loadv1.NewLoadServiceGetCartQuery(carts, cart.get),
		loadv1.NewLoadServiceGetSkuTotalsQuery(totals, srv.getSkuTotals),
	)
	if err := app.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	return app, loadv1connect.ServeLoadService(srv), nil
}

// writeReports combines deliveries already waiting at this destination.
// Each observer acknowledges only after the reports transaction commits.
func (s *server) writeReports(ctx context.Context, group [][]urdr.Delivery[*loadv1.CartEvent]) error {
	if len(group) == 1 {
		return s.apply(ctx, group[0])
	}
	return s.apply(ctx, slices.Concat(group...))
}

// apply commits receipts and increments together. Sort keys so concurrent
// batches that touch the same SKUs take their locks in the same order.
func (s *server) apply(ctx context.Context, batch []urdr.Delivery[*loadv1.CartEvent]) error {
	// Avoid arrays and sorting when only one event is ready.
	if len(batch) == 1 {
		d := batch[0]
		item := d.Event.GetItemAdded()
		if item == nil {
			return nil
		}
		_, err := s.reports.Exec(ctx, `WITH fresh AS (
 INSERT INTO receipts VALUES ($1) ON CONFLICT DO NOTHING RETURNING position
 )
 INSERT INTO totals SELECT $2::text,$3::bigint FROM fresh
 ON CONFLICT(sku) DO UPDATE SET items=totals.items+excluded.items`, d.Position, item.GetSku(), int64(item.GetQuantity()))
		return err
	}
	var positions, skus []string
	var quantities []int32
	for _, d := range batch {
		item := d.Event.GetItemAdded()
		if item == nil {
			continue
		}
		positions = append(positions, d.Position)
		skus = append(skus, item.GetSku())
		quantities = append(quantities, item.GetQuantity())
	}
	if len(positions) == 0 {
		return nil
	}
	_, err := s.reports.Exec(ctx, `WITH incoming AS (
 SELECT DISTINCT ON (position) position, sku, quantity
 FROM unnest($1::text[], $2::text[], $3::int[]) AS i(position, sku, quantity)
 ORDER BY position
 ), fresh AS (
 INSERT INTO receipts SELECT position FROM incoming ON CONFLICT DO NOTHING RETURNING position
 )
 INSERT INTO totals SELECT sku,sum(quantity) FROM incoming JOIN fresh USING(position)
 GROUP BY sku ORDER BY sku ON CONFLICT(sku) DO UPDATE SET items=totals.items+excluded.items`, positions, skus, quantities)
	return err
}

func (s *server) GetTotals(ctx context.Context, req *loadv1.GetTotalsRequest) (*loadv1.GetTotalsResponse, error) {
	c, _, err := s.carts.StateAt(ctx, req.GetCartId(), 0)
	if err != nil {
		return nil, err
	}
	return loadv1.GetTotalsResponse_builder{Items: c.items}.Build(), nil
}

func (s *server) getSkuTotals(ctx context.Context, req *loadv1.GetSkuTotalsRequest) (*loadv1.GetSkuTotalsResponse, error) {
	var items int64
	err := s.reports.QueryRow(ctx, "SELECT COALESCE((SELECT items FROM totals WHERE sku=$1),0)", req.GetSku()).Scan(&items)
	if err != nil {
		return nil, err
	}
	return loadv1.GetSkuTotalsResponse_builder{Items: items}.Build(), nil
}
