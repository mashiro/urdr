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

// TestCommandsOnOneStreamDecideInTurn holds one command in its handler. The
// others wait and decide on what it wrote. A full queue refuses more at once,
// and that is no decision.
func TestCommandsOnOneStreamDecideInTurn(t *testing.T) {
	t.Parallel()
	f := newFixture(t, urdr.WithMaxQueued(1))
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
	move := newTransfer(f)
	f.migrate(t)

	results := make(chan uint64, 2)
	run := func() {
		res, err := slow.Execute(t.Context(), contendedReq("a", 1))
		for urdr.ReasonOf(err) == urdr.ReasonOverloaded {
			// A command below had the only place to wait.
			res, err = slow.Execute(t.Context(), contendedReq("a", 1))
		}
		if err != nil {
			t.Error(err)
		}
		results <- res.Version
	}
	go run()
	<-deciding
	go run()
	// One waits. Until it does, others get its place and end with their
	// deadline.
	overloaded := func(execute func(context.Context) error) error {
		for {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			err := execute(ctx)
			cancel()
			if connect.CodeOf(err) != connect.CodeDeadlineExceeded || t.Context().Err() != nil {
				return err
			}
		}
	}
	for name, execute := range map[string]func(context.Context) error{
		"one stream": func(ctx context.Context) error {
			_, err := f.deposit.Execute(ctx, withID(depositReq("a", 1), "late"))
			return err
		},
		"two streams": func(ctx context.Context) error { _, err := move.Execute(ctx, transferReq("b", "a", 0)); return err },
	} {
		err := overloaded(execute)
		wantCode(t, err, connect.CodeResourceExhausted)
		if _, decided := urdr.DecisionOf(err); decided || urdr.ReasonOf(err) != urdr.ReasonOverloaded {
			t.Errorf("%s: %v, want an overload without a decision", name, err)
		}
	}
	// Other streams are not held up.
	if _, err := f.deposit.Execute(t.Context(), depositReq("b", 1)); err != nil {
		t.Error(err)
	}
	close(release)
	if a, b := <-results, <-results; a != 1 || b != 2 {
		t.Errorf("versions %d and %d, want 1 and 2", a, b)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("decided %d times, want once for each command", got)
	}
	// The refused command was not recorded, and runs now.
	if _, err := f.deposit.Execute(t.Context(), withID(depositReq("a", 1), "late")); err != nil {
		t.Error(err)
	}
}

// TestACommandSentFromADecisionDoesNotWait nests a command on the stream that
// its sender holds, also through another App on the same Cell.
func TestACommandSentFromADecisionDoesNotWait(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	other := newFixtureFor(f.db, f.another)
	for name, inner := range map[string]*urdr.Command[Account, *testv1.DepositRequest]{"same App": f.deposit, "other App": other.deposit} {
		app := newFixtureFor(f.db, f.another)
		if inner == f.deposit {
			app = f
		}
		var nested atomic.Bool
		outer := urdr.NewCommand(app.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
			func(a Account, ctx context.Context, req *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
				if nested.CompareAndSwap(false, true) {
					if _, err := inner.Execute(ctx, depositReq(req.GetAccountId(), 1)); err != nil {
						return nil, err
					}
				}
				return a.Deposit(ctx, depositReq(req.GetAccountId(), req.GetAmount()))
			})
		app.migrate(t)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		res, err := outer.Execute(ctx, contendedReq(name, 1))
		cancel()
		// The Cell refused the version that the nested command replaced.
		if err != nil || res.Version != 2 || res.State.Balance != 2 {
			t.Errorf("%s: %+v, %v", name, res, err)
		}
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
