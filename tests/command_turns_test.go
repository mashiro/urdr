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

// queued is how many commands may wait for one stream.
const queued = 128

// TestCommandsOnOneStreamDecideInTurn holds one command in its handler. The
// others wait and decide on what it wrote. A full queue refuses more at once,
// and that is no decision.
func TestCommandsOnOneStreamDecideInTurn(t *testing.T) {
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
	move := newTransfer(f)
	f.migrate(t)

	results := make(chan uint64, queued+1)
	run := func() {
		res, err := slow.Execute(t.Context(), contendedReq("a", 1))
		for urdr.ReasonOf(err) == urdr.ReasonOverloaded {
			// A command below had the last place to wait.
			res, err = slow.Execute(t.Context(), contendedReq("a", 1))
		}
		if err != nil {
			t.Error(err)
		}
		results <- res.Version
	}
	go run()
	<-deciding
	for range queued {
		go run()
	}
	// Until all of them wait, others get the last place and end with their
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
	versions := map[uint64]bool{}
	for range queued + 1 {
		versions[<-results] = true
	}
	for want := range uint64(queued + 1) {
		if !versions[want+1] {
			t.Errorf("no command got version %d", want+1)
		}
	}
	if got := calls.Load(); got != queued+1 {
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

// TestAWaitingDuplicateGetsTheDecision sends one request twice at once. The
// second waits while the first is decided. It must get the first's result,
// although the handler could not decide it again on the new state.
func TestAWaitingDuplicateGetsTheDecision(t *testing.T) {
	t.Parallel()
	for _, input := range []string{"no input", "loaded input", "two streams"} {
		t.Run(input, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			deciding, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			decide := func(a Account) ([]*testv1.AccountEvent, error) {
				if calls.Add(1) == 1 {
					close(deciding)
					<-release
				}
				if a.Balance > 0 {
					return nil, connect.NewError(connect.CodeInternal, "cannot decide on this state")
				}
				return urdr.Events(testv1.Deposited_builder{Amount: 1}.AccountEvent()), nil
			}
			var execute func(context.Context) error
			switch input {
			case "no input":
				cmd := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
					func(a Account, _ context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
						return decide(a)
					},
					urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
				execute = func(ctx context.Context) error {
					_, err := cmd.Execute(ctx, testv1.NoopRequest_builder{AccountId: "a", CommandId: "k"}.Build())
					return err
				}
			case "loaded input":
				cmd := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
					func(context.Context, *testv1.LimitedDepositRequest) (limit, error) { return limit{}, nil },
					func(a Account, _ context.Context, _ *testv1.LimitedDepositRequest, _ limit) ([]*testv1.AccountEvent, error) {
						return decide(a)
					}, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
				execute = func(ctx context.Context) error {
					_, err := cmd.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: "a", CommandId: "k"}.Build())
					return err
				}
			case "two streams":
				cmd := urdr.NewCommand2(f.accounts, (*testv1.TransferRequest).GetFromId, f.accounts, (*testv1.TransferRequest).GetToId,
					func(s urdr.Both[Account, Account], _ context.Context, _ *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
						events, err := decide(s.A)
						return events, nil, err
					}, urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId), urdr.WithTargetRules[*testv1.TransferRequest]("test"))
				execute = func(ctx context.Context) error {
					req := transferReq("a", "b", 1)
					req.SetCommandId("k")
					_, err := cmd.Execute(ctx, req)
					return err
				}
			}
			f.migrate(t)

			errs := make(chan error, 2)
			go func() { errs <- execute(t.Context()) }()
			<-deciding
			// The copy looks the outcome up before it waits. Its deadline ends a
			// copy only while it waits.
			waits, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			if err := execute(waits); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
				t.Fatalf("a copy did not wait: %v", err)
			}
			started := make(chan struct{})
			go func() { close(started); errs <- execute(t.Context()) }()
			<-started
			time.Sleep(200 * time.Millisecond)
			close(release)
			for range 2 {
				if err := <-errs; err != nil {
					t.Errorf("a copy of the accepted request failed: %v", err)
				}
			}
			if calls.Load() != 1 || countEvents(t, f.cell) != 1 {
				t.Errorf("decided %d times and wrote %d events, want one of each", calls.Load(), countEvents(t, f.cell))
			}
		})
	}
}

// TestADuplicateInAnotherProcessGetsTheDecision lets another process commit
// the request after this one looked its outcome up.
func TestADuplicateInAnotherProcessGetsTheDecision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	f.migrate(t)
	next := newFixtureFor(f.db, f.another)
	bind := func(f *fixture, load func(context.Context) error) *urdr.Command[Account, *testv1.LimitedDepositRequest] {
		return urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
			func(ctx context.Context, _ *testv1.LimitedDepositRequest) (limit, error) { return limit{}, load(ctx) },
			func(a Account, _ context.Context, _ *testv1.LimitedDepositRequest, _ limit) ([]*testv1.AccountEvent, error) {
				if a.Balance > 0 {
					return nil, connect.NewError(connect.CodeInternal, "cannot decide on this state")
				}
				return urdr.Events(testv1.Deposited_builder{Amount: 1}.AccountEvent()), nil
			}, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	}
	req := testv1.LimitedDepositRequest_builder{AccountId: "a", CommandId: "k"}.Build()
	first := bind(next, func(context.Context) error { return nil })
	second := bind(f, func(ctx context.Context) error {
		_, err := first.Execute(ctx, req)
		return err
	})
	if _, err := second.Execute(ctx, req); err != nil {
		t.Error(err)
	}
	if n := countEvents(t, f.cell); n != 1 {
		t.Errorf("%d events, want 1", n)
	}
}

// TestAPairWaitsInOneQueue has transfers wait for busy accounts. None
// takes a place at the idle account that it also names.
func TestAPairWaitsInOneQueue(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	hold, entered := make(chan struct{}), make(chan struct{})
	slow := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		entered <- struct{}{}
		<-hold
		return nil, nil
	})
	move := newTransfer(f)
	f.migrate(t)
	var wg sync.WaitGroup
	busy := []string{"a1", "a2"}
	for _, id := range busy {
		wg.Go(func() {
			if _, err := slow.Execute(ctx, testv1.NoopRequest_builder{AccountId: id}.Build()); err != nil {
				t.Error(err)
			}
		})
		<-entered
	}
	for _, id := range busy {
		// Once the queue of the account is full, another command is refused.
		// Its deadline ends it if it has the last place.
		for range queued {
			wg.Go(func() {
				_, err := move.Execute(ctx, transferReq(id, "z", 0))
				for urdr.ReasonOf(err) == urdr.ReasonOverloaded {
					_, err = move.Execute(ctx, transferReq(id, "z", 0))
				}
				if err != nil {
					t.Error(err)
				}
			})
		}
		eventually(t, "the transfers wait for "+id, func() bool {
			short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			defer cancel()
			_, err := f.deposit.Execute(short, depositReq(id, 1))
			return urdr.ReasonOf(err) == urdr.ReasonOverloaded
		})
	}
	if _, err := f.deposit.Execute(ctx, depositReq("z", 1)); err != nil {
		t.Errorf("a deposit to the idle account: %v", err)
	}
	close(hold)
	wg.Wait()
	for _, id := range append(busy, "z") {
		if _, err := f.deposit.Execute(ctx, depositReq(id, 1)); err != nil {
			t.Errorf("a deposit to %s after the queue: %v", id, err)
		}
	}
}

// TestAnOverloadLoadsNoInput sends commands to an account with a full queue.
// They must not reach what their input is loaded from, but a command that was
// decided before still gets its result.
func TestAnOverloadLoadsNoInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	hold, entered := make(chan struct{}), make(chan struct{})
	slow := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId, func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
		close(entered)
		<-hold
		return nil, nil
	})
	var loads atomic.Int32
	loaded := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(context.Context, *testv1.LimitedDepositRequest) (limit, error) {
			loads.Add(1)
			return limit{Max: 100}, nil
		}, depositUpTo, urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	f.migrate(t)
	decided := testv1.LimitedDepositRequest_builder{AccountId: "a", Amount: 1, CommandId: "decided"}.Build()
	if _, err := loaded.Execute(ctx, decided); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		if _, err := slow.Execute(ctx, testv1.NoopRequest_builder{AccountId: "a"}.Build()); err != nil {
			t.Error(err)
		}
	})
	<-entered
	for range queued {
		wg.Go(func() {
			_, err := f.deposit.Execute(ctx, depositReq("a", 1))
			for urdr.ReasonOf(err) == urdr.ReasonOverloaded {
				_, err = f.deposit.Execute(ctx, depositReq("a", 1))
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	eventually(t, "the queue is full", func() bool {
		short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		_, err := f.deposit.Execute(short, depositReq("a", 1))
		return urdr.ReasonOf(err) == urdr.ReasonOverloaded
	})
	before := loads.Load()
	for range 10 {
		_, err := loaded.Execute(ctx, limitedReq("a", 1))
		wantReason(t, err, urdr.ReasonOverloaded)
	}
	if got := loads.Load(); got != before {
		t.Errorf("refused commands loaded their input %d times", got-before)
	}
	if _, err := loaded.Execute(ctx, decided); err != nil {
		t.Errorf("a decided command under overload: %v", err)
	}
	close(hold)
	wg.Wait()
}
