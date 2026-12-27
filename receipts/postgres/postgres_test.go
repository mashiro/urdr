package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr/receipts/postgres"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func open(t *testing.T, sql string) *pgxpool.Pool {
	t.Helper()
	pool := postgrestest.Pool(t)
	if _, err := pool.Exec(t.Context(), sql); err != nil {
		t.Fatal(err)
	}
	return pool
}

// Batches of two shards can update the same rows in another order.
func TestTransactRunsAgainAfterADeadlock(t *testing.T) {
	t.Parallel()
	pool := open(t, `CREATE TABLE totals (sku text PRIMARY KEY, total bigint NOT NULL); INSERT INTO totals VALUES ('x', 0), ('y', 0)`)
	r := postgres.NewViews(pool)
	var holding, wg sync.WaitGroup
	holding.Add(2)
	var mu sync.Mutex
	runs := 0
	errs := make([]error, 2)
	for i, skus := range [][]string{{"x", "y"}, {"y", "x"}} {
		wg.Go(func() {
			ready := sync.OnceFunc(holding.Done)
			defer ready() // Also when the first update fails.
			errs[i] = r.Transact(t.Context(), func(tx pgx.Tx) error {
				mu.Lock()
				runs++
				mu.Unlock()
				for _, sku := range skus {
					if _, err := tx.Exec(t.Context(), `UPDATE totals SET total = total + 1 WHERE sku = $1`, sku); err != nil {
						return err
					}
					ready()
					holding.Wait()
				}
				return nil
			})
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	var total int64
	if err := pool.QueryRow(t.Context(), `SELECT sum(total) FROM totals`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 4 || runs < 3 {
		t.Errorf("total = %d after %d runs, want 4 after more than the two", total, runs)
	}
}

func TestTransactReturnsOtherErrorsAtOnce(t *testing.T) {
	t.Parallel()
	r := postgres.NewViews(open(t, `SELECT 1`))
	runs := 0
	err := r.Transact(t.Context(), func(tx pgx.Tx) error {
		runs++
		_, err := tx.Exec(context.WithoutCancel(t.Context()), `SELECT FROM missing`)
		return err
	})
	if err == nil || runs != 1 {
		t.Errorf("error = %v after %d runs, want one after a run", err, runs)
	}
}

// The index of the results holds the whole position, and PostgreSQL limits an
// entry to 2704 bytes. Random bytes, because it would compress others.
func TestViewsClaimTheLongestPosition(t *testing.T) {
	t.Parallel()
	s := postgres.NewViews(open(t, postgres.ViewSchema))
	g := register(t, s, generation("v1", "first"))
	source, key := make([]byte, store.MaxSource), make([]byte, store.MaxKey)
	_, _ = rand.Read(source)
	_, _ = rand.Read(key)
	pos := store.Position{Source: string(source), Epoch: store.NewEpoch(), Shard: store.MaxShards - 1, Key: string(key)}.String()
	if err := s.Transact(t.Context(), func(tx pgx.Tx) error {
		_, err := s.Claim(t.Context(), tx, g, []string{pos})
		return err
	}); err != nil {
		t.Error(err)
	}
}
