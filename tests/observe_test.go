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
	ctx := awaitCtx(t)
	f := newFixture(t)
	first := urdr.NewReactor(f.app, "statement")
	written := make(chan string, 1)
	urdr.Observe(first, f.accounts, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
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
	urdr.Observe(reader, next.accounts, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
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
