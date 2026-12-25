package postgres_test

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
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

func TestTakeReturnsTheNewPositions(t *testing.T) {
	t.Parallel()
	pool := open(t, `CREATE SCHEMA reports; CREATE TABLE reports."Sku receipts" (position text COLLATE "C" PRIMARY KEY)`)
	r := postgres.New(pool, "reports.Sku receipts")
	take := func(result error, positions ...string) (taken []string) {
		t.Helper()
		err := r.Transact(t.Context(), func(tx pgx.Tx) (err error) {
			if taken, err = r.Take(t.Context(), tx, positions); err != nil {
				return err
			}
			return result
		})
		if !errors.Is(err, result) {
			t.Fatal(err)
		}
		slices.Sort(taken)
		return taken
	}
	if got := take(errors.New("failed"), "a", "b"); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("took %q", got)
	}
	// The failure took them back. Positions can differ in case alone.
	if got := take(nil, "a", "A"); !slices.Equal(got, []string{"A", "a"}) {
		t.Fatalf("took %q after a failure", got)
	}
	if got := take(nil, "a", "b"); !slices.Equal(got, []string{"b"}) {
		t.Fatalf("took %q, want the new one", got)
	}
}

// Batches of two shards can update the same rows in another order.
func TestTransactRunsAgainAfterADeadlock(t *testing.T) {
	t.Parallel()
	pool := open(t, `CREATE TABLE receipts (position text COLLATE "C" PRIMARY KEY);
		CREATE TABLE totals (sku text PRIMARY KEY, total bigint NOT NULL); INSERT INTO totals VALUES ('x', 0), ('y', 0)`)
	r := postgres.New(pool, "receipts")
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

// Without a unique key every event would look new each time.
func TestTakeRefusesATableWithoutAUniqueKey(t *testing.T) {
	t.Parallel()
	r := postgres.New(open(t, `CREATE TABLE receipts (position text)`), "receipts")
	if err := r.Transact(t.Context(), func(tx pgx.Tx) error {
		_, err := r.Take(t.Context(), tx, []string{"a"})
		return err
	}); err == nil {
		t.Error("the table was accepted")
	}
}

func TestNewRefusesAMalformedName(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"", ".receipts", "reports."} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("New accepted %q", table)
				}
			}()
			postgres.New(new(pgxpool.Pool), table)
		}()
	}
}

func TestTransactReturnsOtherErrorsAtOnce(t *testing.T) {
	t.Parallel()
	r := postgres.New(open(t, `SELECT 1`), "missing")
	runs := 0
	err := r.Transact(t.Context(), func(tx pgx.Tx) error {
		runs++
		_, err := r.Take(context.WithoutCancel(t.Context()), tx, []string{"a"})
		return err
	})
	if err == nil || runs != 1 {
		t.Errorf("error = %v after %d runs, want one after a run", err, runs)
	}
}

// The index of the receipts holds the whole position, and PostgreSQL limits an
// entry to 2704 bytes. Random bytes, because it would compress others.
func TestTakeAcceptsTheLongestPosition(t *testing.T) {
	t.Parallel()
	r := postgres.New(open(t, `CREATE TABLE receipts (position text COLLATE "C" PRIMARY KEY)`), "receipts")
	source, key := make([]byte, store.MaxSource), make([]byte, store.MaxKey)
	_, _ = rand.Read(source)
	_, _ = rand.Read(key)
	pos := store.Position{Source: string(source), Epoch: store.NewEpoch(), Shard: store.MaxShards - 1, Key: string(key)}.String()
	if err := r.Transact(t.Context(), func(tx pgx.Tx) error {
		_, err := r.Take(t.Context(), tx, []string{pos})
		return err
	}); err != nil {
		t.Error(err)
	}
}
