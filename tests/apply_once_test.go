package urdr_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

type accountDelivery = urdr.Delivery[*testv1.AccountEvent]

type accountBatch = func(context.Context, []accountDelivery) error

// onceModel is a running total that is wrong as soon as an event counts twice.
type onceModel struct {
	// handler adds the deposits, then returns what after returns.
	handler func(after func([]accountDelivery) error) accountBatch
	total   func(*testing.T) int64
}

func newOnceModel[Tx any](receipts urdr.Receipts[Tx], add func(context.Context, Tx, int64) error, total func(*testing.T) int64) onceModel {
	return onceModel{total: total, handler: func(after func([]accountDelivery) error) accountBatch {
		return urdr.ApplyOnce(receipts, func(ctx context.Context, tx Tx, batch []accountDelivery) error {
			for _, d := range batch {
				if err := add(ctx, tx, d.Event.GetDeposited().GetAmount()); err != nil {
					return err
				}
			}
			if after == nil {
				return nil
			}
			return after(batch)
		})
	}}
}

func (m onceModel) want(t *testing.T, want int64) {
	t.Helper()
	if got := m.total(t); got != want {
		t.Fatalf("total = %d, want %d", got, want)
	}
}

// memoryModel has no SQL and commits by replacing its contents.
type memoryModel struct {
	mu        sync.Mutex
	committed memoryTx
}

type memoryTx struct {
	taken map[string]bool
	total int64
}

func (m *memoryModel) Transact(_ context.Context, fn func(*memoryTx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	tx := memoryTx{taken: maps.Clone(m.committed.taken), total: m.committed.total}
	if tx.taken == nil {
		tx.taken = map[string]bool{}
	}
	if err := fn(&tx); err != nil {
		return err
	}
	m.committed = tx
	return nil
}

func (m *memoryModel) Take(_ context.Context, tx *memoryTx, positions []string) ([]string, error) {
	var fresh []string
	for _, p := range positions {
		if !tx.taken[p] {
			tx.taken[p] = true
			fresh = append(fresh, p)
		}
	}
	return fresh, nil
}

// sqlReceipts is the example in docs/API.md.
type sqlReceipts struct{ pool *pgxpool.Pool }

func (r sqlReceipts) Transact(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, fn)
}

func (r sqlReceipts) Take(ctx context.Context, tx pgx.Tx, positions []string) ([]string, error) {
	rows, err := tx.Query(ctx, `INSERT INTO sku_receipts (position)
		SELECT unnest($1::text[]) ON CONFLICT DO NOTHING RETURNING position`, positions)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func eachOnceModel(t *testing.T, test func(*testing.T, *fixture, onceModel)) {
	t.Parallel()
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		m := &memoryModel{}
		test(t, newFixture(t), newOnceModel(m, func(_ context.Context, tx *memoryTx, n int64) error {
			tx.total += n
			return nil
		}, func(*testing.T) int64 {
			m.mu.Lock()
			defer m.mu.Unlock()
			return m.committed.total
		}))
	})
	t.Run("sql", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		if _, err := f.db.Exec(t.Context(), `CREATE TABLE sku_receipts (position text PRIMARY KEY);
			CREATE TABLE totals (total bigint NOT NULL); INSERT INTO totals VALUES (0)`); err != nil {
			t.Fatal(err)
		}
		test(t, f, newOnceModel(sqlReceipts{f.db}, func(ctx context.Context, tx pgx.Tx, n int64) error {
			_, err := tx.Exec(ctx, `UPDATE totals SET total = total + $1`, n)
			return err
		}, func(t *testing.T) (total int64) {
			if err := f.db.QueryRow(t.Context(), `SELECT total FROM totals`).Scan(&total); err != nil {
				t.Fatal(err)
			}
			return total
		}))
	})
}

func (f *fixture) deposits(t *testing.T, amounts ...int64) (last string) {
	t.Helper()
	for _, n := range amounts {
		res, err := f.deposit.Execute(t.Context(), depositReq("one", n))
		if err != nil {
			t.Fatal(err)
		}
		last = res.Token
	}
	return last
}

func TestApplyOnceAcrossReplayAndDelivery(t *testing.T) {
	eachOnceModel(t, func(t *testing.T, f *fixture, m onceModel) {
		ctx := awaitCtx(t)
		apply := m.handler(nil)
		reader := urdr.NewReactor(f.app, "totals")
		urdr.ObserveBatch(reader, f.accounts, apply)
		f.migrate(t)
		f.deposits(t, 1, 2)
		// The replay stands for a delivery whose acknowledgement was lost.
		if err := f.accounts.ReplayBatch(ctx, apply); err != nil {
			t.Fatal(err)
		}
		m.want(t, 3)
		last := f.deposits(t, 4)
		urdrtest.Run(t, f.app)
		if err := reader.Await(ctx, last); err != nil {
			t.Fatal(err)
		}
		m.want(t, 7)
	})
}

func TestApplyOnceFailureKeepsNoReceipt(t *testing.T) {
	eachOnceModel(t, func(t *testing.T, f *fixture, m onceModel) {
		ctx := awaitCtx(t)
		f.migrate(t)
		f.deposits(t, 1, 2)
		failed := errors.New("failed after writing")
		if err := f.accounts.ReplayBatch(ctx, m.handler(func([]accountDelivery) error { return failed })); !errors.Is(err, failed) {
			t.Fatalf("error = %v", err)
		}
		m.want(t, 0)
		if err := f.accounts.ReplayBatch(ctx, m.handler(nil)); err != nil {
			t.Fatal(err)
		}
		m.want(t, 3)
	})
}

func TestApplyOncePassesFreshEventsInOrder(t *testing.T) {
	eachOnceModel(t, func(t *testing.T, f *fixture, m onceModel) {
		ctx := awaitCtx(t)
		f.migrate(t)
		f.deposits(t, 1, 2, 3, 4)
		var batch []accountDelivery
		if err := f.accounts.ReplayBatch(ctx, func(_ context.Context, b []accountDelivery) error {
			batch = append(batch, b...)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		var calls [][]uint64
		apply := m.handler(func(b []accountDelivery) error {
			var versions []uint64
			for _, d := range b {
				versions = append(versions, d.Version)
			}
			calls = append(calls, versions)
			return nil
		})
		for _, b := range [][]accountDelivery{batch[1:2], slices.Concat(batch, batch), batch, nil} {
			if err := apply(ctx, b); err != nil {
				t.Fatal(err)
			}
		}
		if len(calls) != 2 || !slices.Equal(calls[0], []uint64{2}) || !slices.Equal(calls[1], []uint64{1, 3, 4}) {
			t.Fatalf("handler took versions %v", calls)
		}
	})
}

// An expired grant can leave two workers with the same batch.
func TestApplyOnceConcurrentDeliveries(t *testing.T) {
	eachOnceModel(t, func(t *testing.T, f *fixture, m onceModel) {
		ctx := awaitCtx(t)
		f.migrate(t)
		f.deposits(t, 1, 2, 3)
		apply := m.handler(nil)
		errs := make([]error, 4)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = f.accounts.ReplayBatch(ctx, apply) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		m.want(t, 6)
	})
}

// A retried skip is older than events the model has already taken.
func TestApplyOnceTakesARetriedSkip(t *testing.T) {
	eachOnceModel(t, func(t *testing.T, f *fixture, m onceModel) {
		ctx := awaitCtx(t)
		var mu sync.Mutex
		refuse := true
		reader := urdr.NewReactor(f.app, "totals")
		urdr.ObserveBatch(reader, f.accounts, m.handler(func(batch []accountDelivery) error {
			mu.Lock()
			defer mu.Unlock()
			if refuse && slices.ContainsFunc(batch, func(d accountDelivery) bool { return d.Event.GetDeposited().GetAmount() == 2 }) {
				return urdr.Skip(errors.New("refused"))
			}
			return nil
		}))
		f.migrate(t)
		last := f.deposits(t, 1, 2, 4)
		urdrtest.Run(t, f.app)
		if err := reader.Await(ctx, last); err != nil {
			t.Fatal(err)
		}
		m.want(t, 5)
		mu.Lock()
		refuse = false
		mu.Unlock()
		skipped, _, err := reader.Skipped(ctx, "", 10)
		if err != nil || len(skipped) != 1 {
			t.Fatalf("skipped %v, error %v", skipped, err)
		}
		if err := reader.Retry(ctx, skipped[0].Position); err != nil {
			t.Fatal(err)
		}
		m.want(t, 7)
	})
}

// paddedModel returns positions as a fixed-width column would.
type paddedModel struct{ memoryModel }

func (m *paddedModel) Take(ctx context.Context, tx *memoryTx, positions []string) ([]string, error) {
	taken, err := m.memoryModel.Take(ctx, tx, positions)
	for i := range taken {
		taken[i] += " "
	}
	return taken, err
}

// Committing the receipts would lose the events.
func TestApplyOnceRefusesPositionsItDidNotGive(t *testing.T) {
	t.Parallel()
	m := &paddedModel{}
	apply := urdr.ApplyOnce(m, func(context.Context, *memoryTx, []accountDelivery) error { return nil })
	var d accountDelivery
	d.Position = "s1.a"
	if err := apply(t.Context(), []accountDelivery{d}); err == nil {
		t.Fatal("the event was dropped without an error")
	}
	if len(m.committed.taken) != 0 {
		t.Fatalf("receipts = %v, want none", m.committed.taken)
	}
}

func TestApplyOnceNeedsReceiptsAndAHandler(t *testing.T) {
	t.Parallel()
	apply := func(context.Context, *memoryTx, []accountDelivery) error { return nil }
	for name, register := range map[string]func(){
		"no receipts": func() { urdr.ApplyOnce(nil, apply) },
		"no handler":  func() { urdr.ApplyOnce[*testv1.AccountEvent](&memoryModel{}, nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			register()
		}()
	}
}
