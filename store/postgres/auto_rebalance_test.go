package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestAutomaticCellExpansion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dir, a := postgrestest.Open(t), postgrestest.Open(t)
	cells := map[string]*postgres.Store{"a": a}
	initial, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 12 {
		k := fmt.Sprint(i)
		if _, err := initial.ResolveRoute(ctx, "carts", k, "a"); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	cells["b"] = postgrestest.Open(t)
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	plan, err := p.Plan(ctx, "b", 100)
	if err != nil || len(plan) != 0 {
		t.Fatalf("unbalanced after adding b: %v %v", plan, err)
	}
	assertOwners(t, dir, 2, 6)
	cells["c"] = postgrestest.Open(t)
	cells["d"] = postgrestest.Open(t)
	results := make(chan error, 3)
	for range 3 {
		go func() {
			other, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
			if err == nil {
				err = other.WaitRebalanced(ctx)
				other.Close()
			}
			results <- err
		}()
	}
	for range 3 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	assertOwners(t, dir, 4, 3)
}

func assertOwners(t *testing.T, dir *postgres.Store, cells, each int) {
	t.Helper()
	var n, minCount, maxCount int
	err := dir.Pool().QueryRow(t.Context(), `SELECT count(*),min(n),max(n) FROM
 (SELECT cell,count(*) AS n FROM urdr_routes WHERE domain='carts' AND phase='' GROUP BY cell) sizes`).Scan(&n, &minCount, &maxCount)
	if err != nil || n != cells || minCount != each || maxCount != each {
		t.Fatalf("expected %d cells with %d keys each, got %d cells with %d..%d keys: %v", cells, each, n, minCount, maxCount, err)
	}
}

func TestAutomaticRebalanceResumes(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, err := a.Append(ctx, keyedAppend(k, 0, k, "added"), nil); err != nil {
			t.Fatal(err)
		}
	}
	cells := map[string]*postgres.Store{"a": a}
	open := func(opts ...postgres.PartitionOption) *postgres.Partitions {
		p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells, opts...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(p.Close)
		return p
	}
	open()
	cells["b"] = b
	staged := open(postgres.WithAutoRebalance(false))
	if err := staged.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 1, 4)
	if _, err := a.Pool().Exec(ctx, "INSERT INTO urdr_registry(kind,name,digest,data) VALUES('reactor','ledger','v1','')"); err != nil {
		t.Fatal(err)
	}
	// Observe a durable handoff before stopping the only automatic worker.
	worker := open()
	for {
		var pending bool
		err := dir.Pool().QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_routes WHERE target='b' AND phase='copying')`).Scan(&pending)
		if err != nil {
			t.Fatal(err)
		}
		if pending {
			break
		}
	}
	worker.Close()
	var incomplete bool
	if err := dir.Pool().QueryRow(ctx, "SELECT rebalance FROM urdr_cells WHERE cell='b'").Scan(&incomplete); err != nil || !incomplete {
		t.Fatalf("lost pending expansion: %v", err)
	}
	if _, err := a.Pool().Exec(ctx, `INSERT INTO urdr_followers(name,shard,seq) SELECT 'ledger',shard,max(seq) FROM urdr_events GROUP BY shard`); err != nil {
		t.Fatal(err)
	}
	restarted := open()
	if err := restarted.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 2, 2)
	// A later ordinary restart must not rebalance a changed load.
	for _, k := range []string{"e", "f"} {
		if _, err := restarted.ResolveRoute(ctx, "carts", k, "a"); err != nil {
			t.Fatal(err)
		}
	}
	again := open()
	if err := again.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	if moves, err := again.Plan(ctx, "b", 10); err != nil || len(moves) != 1 {
		t.Fatalf("restart changed placement: %v %v", moves, err)
	}
}

func TestAutomaticExpansionDrainsMultipleBatches(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	cells := map[string]*postgres.Store{"a": a}
	initial, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	defer initial.Close()
	// Directory assignments can exist before the first event is written.
	if _, err := dir.Pool().Exec(ctx, `INSERT INTO urdr_routes(domain,partition_key,cell)
 SELECT 'carts',n::text,'a' FROM generate_series(1,204) n`); err != nil {
		t.Fatal(err)
	}
	cells["b"] = b
	p, err := postgres.OpenPartitions(ctx, dir, "carts", "cart", cells)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if err := p.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	assertOwners(t, dir, 2, 102)
}
