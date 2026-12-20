package urdr_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// The destination can commit just before the worker loses its acknowledgement.
// Only the application knows how to make that write idempotent.
func TestObserveRedeliversWithTheSamePositionAfterRestart(t *testing.T) {
	t.Parallel()
	t.Run("single", func(t *testing.T) { testInterruptedDelivery(t, false) })
	t.Run("batch", func(t *testing.T) { testInterruptedDelivery(t, true) })
}

func testInterruptedDelivery(t *testing.T, batch bool) {
	register := func(r *urdr.Reactor, f *fixture, handle func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error) {
		if !batch {
			urdr.Observe(r, f.accounts, handle)
			return
		}
		urdr.ObserveBatch(r, f.accounts, func(ctx context.Context, events []urdr.Delivery[*testv1.AccountEvent]) error {
			for _, event := range events {
				if err := handle(ctx, event); err != nil {
					return err
				}
			}
			return nil
		})
	}
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	first := urdr.NewReactor(f.app, "statement")
	written := make(chan string, 1)
	register(first, f, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		select {
		case written <- d.Position:
		case <-ctx.Done():
			return ctx.Err()
		}
		<-ctx.Done()
		return ctx.Err()
	})
	f.migrate(t)
	result, err := f.deposit.Execute(ctx, depositReq("1", 7))
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, f.app)
	select {
	case position := <-written:
		if position != result.Token {
			t.Fatalf("first delivery = %q, want %q", position, result.Token)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop()
	if passed(t, f.db, "statement", result.Token) {
		t.Fatal("acknowledged an interrupted write")
	}
	next := newFixtureFor(f.db, f.another)
	reader := urdr.NewReactor(next.app, "statement")
	delivered := make(chan string, 1)
	register(reader, next, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		select {
		case delivered <- d.Position:
		default:
		}
		return nil
	})
	if err := next.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, next.app)
	if err := reader.Await(ctx, result.Token); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-delivered:
		if got != result.Token {
			t.Fatalf("got %q, want %q", got, result.Token)
		}
	default:
		t.Fatal("missing redelivery")
	}
}

func TestReplayStopsAtInitialHeadsAndLeavesLiveProgressAlone(t *testing.T) {
	accountApps(t, testReplayStopsAtInitialHeadsAndLeavesLiveProgressAlone)
}

func testReplayStopsAtInitialHeadsAndLeavesLiveProgressAlone(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	ctx := awaitCtx(t)
	reader := urdr.NewReactor(f.app, "statement")
	urdr.Observe(reader, f.accounts, func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error { return nil })
	f.migrate(t)
	var want, got []string
	deposit := func() {
		r, err := f.deposit.Execute(ctx, depositReq("1", 10))
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, r.Token)
	}
	for range 101 {
		deposit()
	}
	err := f.accounts.Replay(ctx, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		if len(got) == 0 {
			deposit()
		}
		got = append(got, d.Position)
		return nil
	})
	if err != nil || !slices.Equal(got, want[:101]) {
		t.Fatalf("replay returned %d events, error %v", len(got), err)
	}
	if passed(t, f.db, "statement", want[0]) {
		t.Fatal("replay advanced the live reactor")
	}
	failed := errors.New("write failed")
	err = f.accounts.Replay(ctx, func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error { return failed })
	if !errors.Is(err, failed) {
		t.Fatalf("replay failure = %v", err)
	}
}

func TestObserveBatchRetriesAndReplays(t *testing.T) {
	accountApps(t, testObserveBatchRetriesAndReplays)
}

func testObserveBatchRetriesAndReplays(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	reader := urdr.NewReactor(f.app, "daily")
	var attempts [][]string
	apply := func(_ context.Context, batch []urdr.Delivery[*testv1.AccountEvent]) error {
		var ids []string
		for _, event := range batch {
			ids = append(ids, event.Position)
		}
		attempts = append(attempts, ids)
		if len(attempts) == 1 {
			return errors.New("destination unavailable")
		}
		return nil
	}
	urdr.ObserveBatch(reader, f.accounts, apply)
	f.migrate(t)
	var want []string
	for range 3 {
		result, err := f.deposit.Execute(ctx, depositReq("one", 1))
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, result.Token)
	}
	stop := run(t, f.app)
	if err := reader.Await(ctx, want[2]); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := f.accounts.ReplayBatch(ctx, apply); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 3 {
		t.Fatalf("deliveries: %v", attempts)
	}
	for _, got := range attempts {
		if !slices.Equal(got, want) {
			t.Fatalf("batch = %v, want %v", got, want)
		}
	}
}

func TestReplayBatchRespectsHeadAcrossDeletedEvents(t *testing.T) {
	t.Parallel()
	f := newSingleShardFixture(t)
	f.migrate(t)
	ctx := awaitCtx(t)
	for range 100 {
		if _, err := f.deposit.Execute(ctx, depositReq("live", 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.deposit.Execute(ctx, depositReq("removed", 1)); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(ctx, "removed"); err != nil {
		t.Fatal(err)
	}
	count := 0
	err := f.accounts.ReplayBatch(ctx, func(ctx context.Context, batch []urdr.Delivery[*testv1.AccountEvent]) error {
		if count == 0 {
			if _, err := f.deposit.Execute(ctx, depositReq("later", 1)); err != nil {
				return err
			}
		}
		for _, d := range batch {
			if d.ID != "live" {
				t.Fatalf("unexpected event for %q", d.ID)
			}
		}
		count += len(batch)
		return nil
	})
	if err != nil || count != 100 {
		t.Fatalf("replayed %d events: %v", count, err)
	}
}
