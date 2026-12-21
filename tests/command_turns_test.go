package urdr_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func contendedReq(id string, amount int64) *testv1.ContendedDepositRequest {
	return testv1.ContendedDepositRequest_builder{AccountId: id, Amount: amount}.Build()
}

func TestCommandsOnOneStreamOfOneProcessAllCount(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t, urdr.WithMaxAttempts(100))
	f.migrate(t)

	const senders, each = 16, 10
	var wg sync.WaitGroup
	for range senders {
		wg.Go(func() {
			for range each {
				if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := f.balance(t, "a"); got != senders*each {
		t.Errorf("balance = %d; want %d", got, senders*each)
	}
}

func TestSingleStreamDecisionCanBeOvertakenInTheSameApp(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	deciding, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	slow := urdr.NewCommand(f.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, req *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
			if calls.Add(1) == 1 {
				close(deciding)
				<-release
			}
			return a.Deposit(ctx, depositReq(req.GetAccountId(), req.GetAmount()))
		})
	f.migrate(t)

	done := make(chan error, 1)
	go func() {
		_, err := slow.Execute(t.Context(), contendedReq("a", 1))
		done <- err
	}()
	select {
	case <-deciding:
	case err := <-done:
		t.Fatalf("first command stopped before deciding: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	first, err := f.deposit.Execute(ctx, depositReq("a", 2))
	close(release)
	if slowErr := <-done; slowErr != nil {
		t.Fatal(slowErr)
	}
	if err != nil || first.Version != 1 {
		t.Fatalf("concurrent command at version %d: %v, want version 1", first.Version, err)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("slow command decided %d times, want a retry on the new version", got)
	}
	if got := f.balance(t, "a"); got != 3 {
		t.Errorf("balance = %d, want 3", got)
	}
}

func TestCommandsOnTheSameTwoStreamsInEitherOrderAllSucceed(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	f := newFixture(t)
	move := newTransfer(f)
	f.migrate(t)
	for _, id := range []string{"a", "b"} {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 1000)); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for i := range 8 {
		from, to := "a", "b"
		if i%2 == 1 {
			from, to = "b", "a"
		}
		wg.Go(func() {
			for range 10 {
				if _, err := move.Execute(ctx, transferReq(from, to, 1)); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if a, b := f.balance(t, "a"), f.balance(t, "b"); a != 1000 || b != 1000 {
		t.Errorf("balances = %d, %d; want 1000, 1000", a, b)
	}
}

func TestCanceledCommandCannotOvertakeAnActiveDecision(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	deciding, release := make(chan struct{}), make(chan struct{})
	var blocked atomic.Bool
	deposit := urdr.NewCommand(f.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
			if blocked.CompareAndSwap(false, true) {
				close(deciding)
				<-release
			}
			return a.Deposit(ctx, depositReq(cmd.GetAccountId(), cmd.GetAmount()))
		})
	f.migrate(t)

	first := make(chan error, 1)
	go func() {
		_, err := deposit.Execute(context.Background(), contendedReq("a", 1))
		first <- err
	}()
	<-deciding
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := deposit.Execute(ctx, contendedReq("a", 1))
	wantCode(t, err, connect.CodeCanceled)
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if got := f.balance(t, "a"); got != 1 {
		t.Errorf("balance = %d; want 1", got)
	}
}

func TestCommandsOnOneStreamOfTwoProcessesAllCount(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	other := newFixtureFor(f.db, f.another)

	var done atomic.Int64
	var wg sync.WaitGroup
	for i := range 8 {
		deposit := f.deposit
		if i%2 == 1 {
			deposit = other.deposit
		}
		wg.Go(func() {
			for range 10 {
				_, err := deposit.Execute(ctx, depositReq("a", 1))
				switch {
				case err == nil:
					done.Add(1)
				case connect.CodeOf(err) != connect.CodeAborted:
					// Aborted is a command that lost to the other process
					// more often than it tries.
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := f.balance(t, "a"); got != done.Load() {
		t.Errorf("balance = %d; want %d, the commands that succeeded", got, done.Load())
	}
}
