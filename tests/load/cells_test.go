package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	loadv1 "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/load/v1/loadv1connect"
	"github.com/mashiro/urdr/routing"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/urdrtest"
)

func TestCellLatency(t *testing.T) {
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(100-i) * time.Millisecond
	}
	p95, p99 := latencyPercentiles(samples)
	if p95 != 95*time.Millisecond || p99 != 99*time.Millisecond {
		t.Fatal(p95, p99)
	}
}

func latencyPercentiles(samples []time.Duration) (time.Duration, time.Duration) {
	slices.Sort(samples)
	return samples[(95*len(samples)-1)/100], samples[(99*len(samples)-1)/100]
}

type loadCell struct {
	app       *urdr.App
	router    *routing.Router[loadv1connect.LoadServiceClient]
	reports   *pgxpool.Pool
	conflicts atomic.Int64
}

func databaseURL(addr, db string) string {
	return "postgres://postgres:urdr@" + addr + "/" + db + "?sslmode=disable&pool_max_conns=32"
}

func startLoadCell(t *testing.T, dir *postgres.Store, addr string, i int, client *http.Client) *loadCell {
	t.Helper()
	ctx := t.Context()
	c := new(loadCell)
	cfg, err := pgxpool.ParseConfig(databaseURL(addr, "events"))
	if err != nil {
		t.Fatal(err)
	}
	onError := cfg.ConnConfig.OnPgError
	cfg.ConnConfig.OnPgError = func(conn *pgconn.PgConn, err *pgconn.PgError) bool {
		if err.Code == "40001" || err.Code == "40P01" {
			c.conflicts.Add(1)
		}
		return onError(conn, err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	local := postgres.New(pool)
	c.reports, err = pgxpool.New(ctx, databaseURL(addr, "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.reports.Close)
	app, service, err := newServer(ctx, local, c.reports, 0)
	if err != nil {
		t.Fatal(err)
	}
	c.app = app
	srv := httptest.NewServer(app.Handler(service))
	t.Cleanup(srv.Close)
	cell, err := postgres.JoinCell(ctx, dir, local, postgres.CellConfig{Domain: "carts", StreamType: "cart", Name: fmt.Sprint(i), Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cell.Close)
	if err := cell.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	c.router = routing.Discover(cell, func(url string) loadv1connect.LoadServiceClient {
		return loadv1connect.NewLoadServiceClient(connect.NewClient(connecthttp.NewTransport(client, url)))
	})
	urdrtest.Run(t, app)
	return c
}

func (c *loadCell) add(ctx context.Context, id string) error {
	dst, err := c.router.Resolve(ctx, id)
	if err != nil {
		return err
	}
	res, err := dst.AddItem(ctx, loadv1.AddItemRequest_builder{CartId: id, Sku: "apple", Quantity: 1, CommandId: id}.Build())
	if err != nil {
		return err
	}
	if res.GetVersion() != 1 || res.GetToken() == "" {
		return fmt.Errorf("bad outcome for %s", id)
	}
	return nil
}

// driveCells issues one command per fresh stream. Include routing and the
// final in-flight requests in the wall time. Do not retry client errors.
func driveCells(t *testing.T, cells []*loadCell, workers, round int, duration time.Duration) int {
	t.Helper()
	ctx := t.Context()
	var wg sync.WaitGroup
	samples := make([][]time.Duration, workers)
	var failures atomic.Int64
	start := time.Now()
	until := start.Add(duration)
	for i := range workers {
		wg.Go(func() {
			for j := 0; time.Now().Before(until); j++ {
				id := fmt.Sprintf("%d-%d-%d", round, i, j)
				before := time.Now()
				if err := cells[i%len(cells)].add(ctx, id); err != nil {
					if failures.Add(1) == 1 {
						t.Log(err)
					}
					continue
				}
				samples[i] = append(samples[i], time.Since(before))
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	all := slices.Concat(samples...)
	if len(all) == 0 {
		t.Fatal("no successful commands")
	}
	p95, p99 := latencyPercentiles(all)
	var lag time.Duration
	var behind uint64
	var conflicts int64
	for _, c := range cells {
		conflicts += c.conflicts.Swap(0)
		st, err := c.app.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range st.Reactors {
			lag = max(lag, r.Lag)
			behind += r.Behind
		}
	}
	t.Logf("round=%d cells=%d clients=%d elapsed=%s ok=%d errors=%d writes/s=%.1f p95=%s p99=%s conflicts=%d behind=%d lag=%s", round, len(cells), workers, elapsed, len(all), failures.Load(), float64(len(all))/elapsed.Seconds(), p95, p99, conflicts, behind, lag)
	if failures.Load() != 0 {
		t.Fail()
	}
	return len(all)
}

// TestCellLoad runs only on the disposable databases from mise run load-cells.
func TestCellLoad(t *testing.T) {
	addrs := strings.Fields(os.Getenv("CELL_ADDRS"))
	if len(addrs) == 0 {
		t.Skip("use mise run load-cells")
	}
	workers, err := strconv.Atoi(os.Getenv("CELL_CLIENTS"))
	if err != nil || workers < 1 {
		t.Fatal("invalid client count")
	}
	ctx := t.Context()
	dir, err := postgres.Open(ctx, databaseURL(os.Getenv("CELL_DIRECTORY"), "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dir.Close)
	if err := dir.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Keep one idle connection per potential caller at each endpoint. The
	// default idle limit of two can exhaust loopback ports during long runs.
	transport := &http.Transport{MaxIdleConnsPerHost: workers}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	var cells []*loadCell
	for i, addr := range addrs {
		cells = append(cells, startLoadCell(t, dir, addr, i, client))
	}
	total := 0
	for round, d := range []time.Duration{5 * time.Second, 20 * time.Second, 20 * time.Second} {
		total += driveCells(t, cells, workers, round, d)
	}
	var got int
	for _, c := range cells {
		urdrtest.Settle(t, c.app)
		var receipts, items int
		if err := c.reports.QueryRow(ctx, "SELECT (SELECT count(*) FROM receipts),COALESCE(sum(items),0) FROM totals").Scan(&receipts, &items); err != nil {
			t.Fatal(err)
		}
		if receipts != items || items == 0 {
			t.Fatal(receipts, items)
		}
		got += items
	}
	if got != total {
		t.Fatalf("observed %d, want %d", got, total)
	}
}
