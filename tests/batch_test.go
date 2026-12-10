package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// newSingleShardFixture creates a fixture on a 1-shard PostgreSQL store so
// multi-stream batching tests see events across stream types in one shard
// batch in deterministic order.
func newSingleShardFixture(t *testing.T) *fixture {
	t.Helper()
	pool := postgrestest.Pool(t)
	return newFixtureFor(pool, func() store.Store { return postgres.New(pool, postgres.WithShards(1)) })
}

// oneDeposit is a command's decision of one deposit, on whatever stream
// it runs on.
func oneDeposit(_ Account, _ context.Context, amount int64) ([]*testv1.AccountEvent, error) {
	return urdr.Events(testv1.Deposited_builder{Amount: amount}.AccountEvent()), nil
}

// batchStreams adds the savings and other stream types to the fixture's
// app, with a deposit command on each.
func batchStreams(f *fixture) (savings *urdr.Stream[Account, *testv1.AccountEvent], toSavings, toOther func(t *testing.T, amount int64) string) {
	savings = urdr.NewStream[Account, *testv1.AccountEvent](f.app, "savings")
	other := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "other")
	s := urdr.NewCommand(savings, (*testv1.LimitedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
			return oneDeposit(a, ctx, cmd.GetAmount())
		})
	o := urdr.NewCommand(other, (*testv1.ContendedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
			return oneDeposit(a, ctx, cmd.GetAmount())
		})
	toSavings = func(t *testing.T, amount int64) string {
		t.Helper()
		res, err := s.Execute(t.Context(), testv1.LimitedDepositRequest_builder{AccountId: "1", Amount: amount}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return res.Token
	}
	toOther = func(t *testing.T, amount int64) string {
		t.Helper()
		res, err := o.Execute(t.Context(), testv1.ContendedDepositRequest_builder{AccountId: "1", Amount: amount}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return res.Token
	}
	return savings, toSavings, toOther
}

func depositTo(t *testing.T, f *fixture, amount int64) string {
	t.Helper()
	res, err := f.deposit.Execute(t.Context(), depositReq("1", amount))
	if err != nil {
		t.Fatal(err)
	}
	return res.Token
}

// amounts are the deposits' amounts, in order.
func amounts(es []urdr.Envelope[*testv1.AccountEvent]) []int64 {
	var as []int64
	for _, e := range es {
		as = append(as, e.Event.GetDeposited().GetAmount())
	}
	return as
}

func TestBatchHandlersGetRunsUpToAnotherHandledStreamType(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	savings, toSavings, toOther := batchStreams(f)
	var mu sync.Mutex
	var calls []string
	p := urdr.NewBackground(f.app, "runs")
	urdr.OnBatch(p, f.accounts, func(_ context.Context, _ store.Tx, es []urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, fmt.Sprint("account ", amounts(es)))
		return nil
	})
	urdr.On(p, savings, func(_ context.Context, _ store.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, fmt.Sprint("savings ", e.Event.GetDeposited().GetAmount()))
		return nil
	})
	f.migrate(t)
	// Stored before Run, so that the projection reads them in one batch.
	depositTo(t, f, 1)
	toOther(t, 100) // a stream type the projection does not handle
	depositTo(t, f, 2)
	toSavings(t, 10)
	last := depositTo(t, f, 3)
	f.readable(t, 5)
	run(t, f.app)
	if err := p.Await(awaitCtx(t), last); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"account [1 2]", "savings 10", "account [3]"}
	if !slices.Equal(calls, want) {
		t.Errorf("calls = %q, want %q", calls, want)
	}
}

func TestAFailingBatchIsAppliedAgainFromItsFirstEvent(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	savings, toSavings, _ := batchStreams(f)
	var mu sync.Mutex
	var runs [][]int64
	failed := false
	p := urdr.NewBackground(f.app, "ledger")
	urdr.OnBatch(p, f.accounts, func(ctx context.Context, tx store.Tx, es []urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		runs = append(runs, amounts(es))
		fail := !failed && slices.Contains(amounts(es), 3)
		failed = failed || fail
		mu.Unlock()
		if fail {
			return connect.Errorf(connect.CodeUnavailable, "down for a moment")
		}
		return insertLedger(ctx, tx, es)
	})
	urdr.On(p, savings, projectLedger)
	f.migrate(t, ledgerTable)
	// Stored before Run, so that the projection reads them in one batch.
	depositTo(t, f, 1)
	toSavings(t, 10)
	depositTo(t, f, 2)
	last := depositTo(t, f, 3)
	f.readable(t, 4)
	run(t, f.app)
	if err := p.Await(awaitCtx(t), last); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := f.db.QueryRow(t.Context(), `SELECT count(*) FROM ledger`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Errorf("ledger rows = %d, want 4", n)
	}
	mu.Lock()
	defer mu.Unlock()
	// The first batch fails on [2 3], applies what came before it, then
	// [2 3] again.
	want := [][]int64{{1}, {2, 3}, {1}, {2, 3}}
	if !slices.EqualFunc(runs, want, slices.Equal) {
		t.Errorf("runs = %v, want %v", runs, want)
	}
}

// insertLedger writes the deposits to the ledger with one statement; the
// ledger's key refuses an event applied twice.
func insertLedger(ctx context.Context, tx store.Tx, es []urdr.Envelope[*testv1.AccountEvent]) error {
	var values []string
	var args []any
	for i, e := range es {
		values = append(values, fmt.Sprintf("($%d, $%d, $%d, $%d, $%d)", 5*i+1, 5*i+2, 5*i+3, 5*i+4, 5*i+5))
		args = append(args, e.Key().String(), e.ID, e.Version, e.Event.GetDeposited().GetAmount(), e.RecordedAt)
	}
	return tx.Exec(ctx, `INSERT INTO ledger (event_key, account_id, version, amount, recorded_at) VALUES `+strings.Join(values, ", "), args...)
}

func TestAFailingBatchStopsOnTheEventItFailsOn(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newSingleShardFixture(t)
	_, _, toOther := batchStreams(f)
	ledger := urdr.NewBackground(f.app, "ledger")
	urdr.OnBatch(ledger, f.accounts, func(ctx context.Context, tx store.Tx, es []urdr.Envelope[*testv1.AccountEvent]) error {
		if slices.Contains(amounts(es), 13) {
			return errors.New("unlucky")
		}
		return insertLedger(ctx, tx, es)
	})
	f.migrate(t, ledgerTable)
	// Stored before Run, so that the projection reads them in one run.
	depositTo(t, f, 1)
	toOther(t, 100) // a stream type the projection does not handle
	depositTo(t, f, 2)
	unlucky := depositTo(t, f, 13)
	last := depositTo(t, f, 4)
	run(t, f.app)

	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	if got := ledgerRows(t, f.db); got != 2 {
		t.Errorf("ledger rows = %d, want the 2 before the event it fails on", got)
	}
	if err := ledger.SkipFailed(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Await(ctx, last); err != nil {
		t.Fatal(err)
	}
	skipped, err := ledger.Skipped(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(skipped) != 1 || skipped[0].Key.String() != localToken(unlucky) {
		t.Fatalf("skipped = %v, want the event of 13 at %s", skipped, unlucky)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3 without the skipped one", got)
	}
}

func TestAnInlineBatchHandlerGetsACommandsEventsTogether(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var calls [][]int64
	urdr.OnBatch(urdr.NewInline(f.app, "batches"), f.accounts, func(_ context.Context, _ store.Tx, es []urdr.Envelope[*testv1.AccountEvent]) error {
		calls = append(calls, amounts(es))
		return nil
	})
	several := urdr.NewCommand(f.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
		func(_ Account, _ context.Context, cmd *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
			var events []*testv1.AccountEvent
			for i := range cmd.GetAmount() {
				events = append(events, testv1.Deposited_builder{Amount: i + 1}.AccountEvent())
			}
			return events, nil
		})
	f.migrate(t)
	if _, err := several.Execute(t.Context(), testv1.ContendedDepositRequest_builder{AccountId: "1", Amount: 3}.Build()); err != nil {
		t.Fatal(err)
	}
	if want := [][]int64{{1, 2, 3}}; !slices.EqualFunc(calls, want, slices.Equal) {
		t.Errorf("calls = %v, want %v", calls, want)
	}
}

func TestMixingBatchAndSingleHandlersPanics(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	p := urdr.NewBackground(f.app, "mixed")
	urdr.On(p, f.accounts, projectLedger)
	v := panics(func() {
		urdr.OnBatch(p, f.accounts, func(context.Context, store.Tx, []urdr.Envelope[*testv1.AccountEvent]) error { return nil })
	})
	if s, _ := v.(string); !strings.Contains(s, "both OnBatch and On") {
		t.Errorf("panic = %v, want one naming the mix", v)
	}
}
