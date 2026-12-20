package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres"
)

func TestExecuteAppendsEventsAndReportsWhereTheyLanded(t *testing.T) {
	accountApps(t, testExecuteAppendsEventsAndReportsWhereTheyLanded)
}

func testExecuteAppendsEventsAndReportsWhereTheyLanded(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Type + "-" + res.ID; got != "account-1" {
		t.Errorf("stream id = %q, want account-1", got)
	}
	if got := res.Version; got != 1 {
		t.Errorf("version = %d, want 1", got)
	}
	first := res.Token
	if first == "" {
		t.Error("token = \"\", want the event's token")
	}

	res, err = f.deposit.Execute(ctx, depositReq("1", 10))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Version; got != 2 {
		t.Errorf("version = %d, want 2", got)
	}
	k1 := tokenKey(t, first)
	k2 := tokenKey(t, res.Token)
	if k2.Shard != k1.Shard || k2.Seq <= k1.Seq {
		t.Errorf("key = %s, want same shard and seq after %s", k2, k1)
	}
}

func TestRespondServesTheCommandAsAnRPC(t *testing.T) {
	accountApps(t, testRespondServesTheCommandAsAnRPC)
}

func testRespondServesTheCommandAsAnRPC(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	open := urdr.Respond(f.open, func(r urdr.Result[Account]) *testv1.OpenResponse {
		return testv1.OpenResponse_builder{Version: r.Version, Token: r.Token}.Build()
	})

	res, err := open(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if res.GetVersion() != 1 || res.GetToken() == "" {
		t.Errorf("response = %v, want version 1 and the event's token", res)
	}
	_, err = open(ctx, openReq("1", "a@example.com"))
	wantCode(t, err, connect.CodeFailedPrecondition)
}

func TestHandlerDecidesOnTheStreamsState(t *testing.T) {
	accountApps(t, testHandlerDecidesOnTheStreamsState)
}

func testHandlerDecidesOnTheStreamsState(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.withdraw.Execute(ctx, withdrawReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	_, err := f.withdraw.Execute(ctx, withdrawReq("1", 1))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if got := countEvents(t, f.db); got != 2 {
		t.Errorf("events = %d, want 2", got)
	}
}

func TestHandlerConnectErrorKeepsItsCode(t *testing.T) {
	accountApps(t, testHandlerConnectErrorKeepsItsCode)
}

func testHandlerConnectErrorKeepsItsCode(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)

	_, err := f.deposit.Execute(context.Background(), depositReq("1", 0))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestStreamsAreSeparate(t *testing.T) { accountApps(t, testStreamsAreSeparate) }

func testStreamsAreSeparate(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	_, err := f.withdraw.Execute(ctx, withdrawReq("2", 10))
	wantCode(t, err, connect.CodeFailedPrecondition)
}

func TestExecuteReturnsTheNewState(t *testing.T) { accountApps(t, testExecuteReturnsTheNewState) }

func testExecuteReturnsTheNewState(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	if _, err := f.deposit.Execute(ctx, depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	res, err := f.deposit.Execute(ctx, withID(depositReq("1", 5), "k"))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != 15 || res.Version != 2 || res.ID != "1" || res.Token == "" {
		t.Errorf("result = %+v", res)
	}

	// A repeat gets the state the command produced, not a later one.
	if _, err := f.deposit.Execute(ctx, depositReq("1", 100)); err != nil {
		t.Fatal(err)
	}
	again, err := f.deposit.Execute(ctx, withID(depositReq("1", 5), "k"))
	if err != nil {
		t.Fatal(err)
	}
	if again.State.Balance != 15 || again.Version != 2 || again.Token != res.Token {
		t.Errorf("repeat = %+v, want %+v", again, res)
	}
}

func TestNoEventsIsASuccess(t *testing.T) { accountApps(t, testNoEventsIsASuccess) }

func testNoEventsIsASuccess(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	noop := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return nil, nil
		})

	res, err := noop.Execute(ctx, testv1.NoopRequest_builder{AccountId: "1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 0 || res.Token != "" {
		t.Errorf("result = %+v, want version 0 and no token", res)
	}
}

func TestAnEventWithoutItsCaseSetIsRefused(t *testing.T) {
	accountApps(t, testAnEventWithoutItsCaseSetIsRefused)
}

func testAnEventWithoutItsCaseSetIsRefused(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	bad := urdr.NewCommand(f.accounts, (*testv1.EmptyEventRequest).GetAccountId,
		func(Account, context.Context, *testv1.EmptyEventRequest) ([]*testv1.AccountEvent, error) {
			return urdr.Events(&testv1.AccountEvent{}), nil
		})

	_, err := bad.Execute(context.Background(), testv1.EmptyEventRequest_builder{AccountId: "1"}.Build())
	wantCode(t, err, connect.CodeInternal)
	if got := countEvents(t, f.db); got != 0 {
		t.Errorf("events = %d, want 0", got)
	}
}

func TestRepeatedCommandGetsTheFirstResult(t *testing.T) {
	accountApps(t, testRepeatedCommandGetsTheFirstResult)
}

func testRepeatedCommandGetsTheFirstResult(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	first, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1"))
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1"))
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.Token != first.Token {
		t.Errorf("repeat = %+v, want %+v", again, first)
	}
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}

func TestRepeatedRejectionGetsTheFirstRejection(t *testing.T) {
	accountApps(t, testRepeatedRejectionGetsTheFirstRejection)
}

func testRepeatedRejectionGetsTheFirstRejection(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	_, err := f.withdraw.Execute(ctx, withID(withdrawReq("1", 10), "k1"))
	wantCode(t, err, connect.CodeFailedPrecondition)
	if _, err := f.deposit.Execute(ctx, depositReq("1", 100)); err != nil {
		t.Fatal(err)
	}
	// The balance would now allow it, but the command was already decided.
	_, err = f.withdraw.Execute(ctx, withID(withdrawReq("1", 10), "k1"))
	wantCode(t, err, connect.CodeFailedPrecondition)
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Message() != "insufficient balance" {
		t.Errorf("error = %v, want the first rejection's message", err)
	}
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}

func TestAKeyReusedForAnotherCommandIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)

	if _, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1")); err != nil {
		t.Fatal(err)
	}
	_, err := f.withdraw.Execute(ctx, withID(withdrawReq("1", 10), "k1"))
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = f.deposit.Execute(ctx, withID(depositReq("2", 10), "k1"))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestConcurrentRepeatsRunOnce(t *testing.T) { accountApps(t, testConcurrentRepeatsRunOnce) }

func testConcurrentRepeatsRunOnce(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	// One attempt: a repeat returns the outcome recorded for its id
	// without losing a race and deciding again.
	f := newFixture(t, urdr.WithMaxAttempts(1))
	f.migrate(t)

	const rounds, n = 10, 8
	for round := range rounds {
		id, key := fmt.Sprint(round), fmt.Sprint("k", round)
		results := make([]string, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				res, err := f.deposit.Execute(ctx, withID(depositReq(id, 10), key))
				errs[i] = err
				if err == nil {
					results[i] = res.Token
				}
			})
		}
		wg.Wait()
		for i := range n {
			if errs[i] != nil {
				t.Fatal(errs[i])
			}
			if results[i] != results[0] {
				t.Errorf("round %d: result %d = token %q, want %q", round, i, results[i], results[0])
			}
		}
	}
	if got := countEvents(t, f.db); got != rounds {
		t.Errorf("events = %d, want %d", got, rounds)
	}
}

func TestConcurrentCommandsAreDecidedAgain(t *testing.T) {
	accountApps(t, testConcurrentCommandsAreDecidedAgain)
}

func testConcurrentCommandsAreDecidedAgain(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t, urdr.WithMaxAttempts(100))
	f.migrate(t)

	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Go(func() {
			_, errs[i] = f.deposit.Execute(ctx, depositReq("1", 1))
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.State.Balance != n+1 || res.Version != n+1 {
		t.Errorf("result = %+v, want balance and version %d", res, n+1)
	}
}

func TestLosingTooManyRacesIsAConflict(t *testing.T) {
	accountApps(t, testLosingTooManyRacesIsAConflict)
}

func testLosingTooManyRacesIsAConflict(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t, urdr.WithMaxAttempts(3))
	f.migrate(t)

	var decisions atomic.Int32
	// Every decision is overtaken by another command on the same stream.
	contended := urdr.NewCommand(f.accounts, (*testv1.ContendedDepositRequest).GetAccountId,
		func(a Account, ctx context.Context, cmd *testv1.ContendedDepositRequest) ([]*testv1.AccountEvent, error) {
			decisions.Add(1)
			if _, err := f.deposit.Execute(ctx, depositReq(cmd.GetAccountId(), 1)); err != nil {
				return nil, err
			}
			return a.Deposit(ctx, depositReq(cmd.GetAccountId(), cmd.GetAmount()))
		})

	_, err := contended.Execute(ctx, testv1.ContendedDepositRequest_builder{AccountId: "1", Amount: 1}.Build())
	wantCode(t, err, connect.CodeAborted)
	if got := decisions.Load(); got != 3 {
		t.Errorf("decisions = %d, want 3", got)
	}
}

func TestCommandIDsExpireAfterTheRetention(t *testing.T) {
	t.Run("embedded", func(t *testing.T) { testCommandIDsExpireAfterTheRetention(t, newRetainingFixture) })
	t.Run("cell", func(t *testing.T) {
		testCommandIDsExpireAfterTheRetention(t, func(t *testing.T, d time.Duration) *fixture {
			return newCellFixtureWith(t, []postgres.Option{postgres.WithOutcomeRetention(d)})
		})
	})
}
func testCommandIDsExpireAfterTheRetention(t *testing.T, newRetainingFixture func(*testing.T, time.Duration) *fixture) {
	t.Parallel()
	ctx := context.Background()
	f := newRetainingFixture(t, time.Millisecond)
	f.migrate(t)

	for range 2 {
		if _, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := countEvents(t, f.db); got != 2 {
		t.Errorf("events = %d, want 2 (the key had expired)", got)
	}
}

// A retention longer than 32 bits of microseconds (about 36 minutes), as
// a real one is, still keeps the command id.
func TestCommandIDsAreKeptWithinALongRetention(t *testing.T) {
	t.Run("embedded", func(t *testing.T) { testCommandIDsAreKeptWithinALongRetention(t, newRetainingFixture) })
	t.Run("cell", func(t *testing.T) {
		testCommandIDsAreKeptWithinALongRetention(t, func(t *testing.T, d time.Duration) *fixture {
			return newCellFixtureWith(t, []postgres.Option{postgres.WithOutcomeRetention(d)})
		})
	})
}
func testCommandIDsAreKeptWithinALongRetention(t *testing.T, newRetainingFixture func(*testing.T, time.Duration) *fixture) {
	t.Parallel()
	ctx := context.Background()
	f := newRetainingFixture(t, 24*time.Hour)
	f.migrate(t)

	for range 2 {
		if _, err := f.deposit.Execute(ctx, withID(depositReq("1", 10), "k1")); err != nil {
			t.Fatal(err)
		}
	}
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1 (the second run replays the first)", got)
	}
}

func TestStreamTypesAreUnique(t *testing.T) { accountApps(t, testStreamTypesAreUnique) }

func testStreamTypesAreUnique(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	defer func() {
		if recover() == nil {
			t.Error("a second stream named account did not panic")
		}
	}()
	urdr.NewStream[Account, *testv1.AccountEvent](f.app, "account")
}

func TestAFailureThatIsNotADecisionIsNotRecordedUnderTheCommandID(t *testing.T) {
	accountApps(t, testAFailureThatIsNotADecisionIsNotRecordedUnderTheCommandID)
}

func testAFailureThatIsNotADecisionIsNotRecordedUnderTheCommandID(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	var calls atomic.Int32
	flaky := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			if calls.Add(1) == 1 {
				return nil, fmt.Errorf("looking up the price: %w", context.DeadlineExceeded)
			}
			return nil, nil
		}, urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	req := testv1.NoopRequest_builder{AccountId: "1", CommandId: "k"}.Build()

	_, err := flaky.Execute(ctx, req)
	wantCode(t, err, connect.CodeDeadlineExceeded)
	// A retry with the same id runs again rather than replaying the failure.
	if _, err := flaky.Execute(ctx, req); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

func TestACancelledRequestIsCanceledNotInternal(t *testing.T) {
	accountApps(t, testACancelledRequestIsCanceledNotInternal)
}

func testACancelledRequestIsCanceledNotInternal(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := f.deposit.Execute(ctx, depositReq("1", 1))
	wantCode(t, err, connect.CodeCanceled)
}

func TestMaxAttemptsBelowOneIsRefused(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Error("WithMaxAttempts(0) did not panic")
		}
	}()
	urdr.New(nil, urdr.WithMaxAttempts(0))
}

func TestARepeatedCommandThatAppendedNothingReplaysTheStateAtItsVersion(t *testing.T) {
	accountApps(t, testARepeatedCommandThatAppendedNothingReplaysTheStateAtItsVersion)
}

func testARepeatedCommandThatAppendedNothingReplaysTheStateAtItsVersion(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	noop := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil },
		urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	req := testv1.NoopRequest_builder{AccountId: "1", CommandId: "k"}.Build()
	first, err := noop.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 1)); err != nil {
		t.Fatal(err)
	}
	again, err := noop.Execute(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != 1 || again.Token != "" || again.State.Balance != 5 || again.Version != first.Version {
		t.Errorf("repeat = %+v, want version 1, no token and the balance of 5", again)
	}
}

// A command naming no stream id is invalid, rather than every such command
// sharing one stream.
func TestACommandWithoutAStreamIDIsInvalid(t *testing.T) {
	accountApps(t, testACommandWithoutAStreamIDIsInvalid)
}

func testACommandWithoutAStreamIDIsInvalid(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	_, err := f.deposit.Execute(context.Background(), depositReq("", 1))
	wantCode(t, err, connect.CodeInvalidArgument)
	if n := countEvents(t, f.db); n != 0 {
		t.Errorf("events = %d, want none", n)
	}
}

// A command sent again is decided again, on the state its first run left, and gets the first result whatever the
// handler decides then.
func TestARepeatedCommandTheHandlerNowRejectsReplaysItsSuccess(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := withID(openReq("1", "a@example.com"), "race")
	first, err := open.Execute(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// The account is open now: the handler rejects opening it.
	again, err := open.Execute(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.Token != first.Token || again.State != first.State {
		t.Fatalf("repeat = %+v, want %+v", again, first)
	}
}

// The load of a command sent again runs again, and what it rejects then is
// not the command's outcome: the first result is.
func TestALoadRejectionOfACommandSentAgainReplaysItsSuccess(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	loads := 0
	open := urdr.NewCommandWith(accounts, (*testv1.OpenRequest).GetAccountId,
		func(context.Context, *testv1.OpenRequest) (struct{}, error) {
			loads++
			if loads > 1 {
				return struct{}{}, connect.NewError(connect.CodeFailedPrecondition, "already opened")
			}
			return struct{}{}, nil
		},
		func(a Account, ctx context.Context, req *testv1.OpenRequest, _ struct{}) ([]*testv1.AccountEvent, error) {
			return a.OpenAccount(ctx, req)
		},
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := withID(openReq("1", "a@example.com"), "race")
	first, err := open.Execute(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	again, err := open.Execute(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if loads != 2 || again.Version != first.Version || again.Token != first.Token || again.State != first.State {
		t.Fatalf("repeat = %+v after %d loads, want %+v after 2", again, loads, first)
	}
}

func TestRepeatedRejectionPreservesDetails(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	detail, err := connectproto.NewErrorDetail(&errdetails.BadRequest{
		FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "email", Description: "already taken"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Unknown detail types must survive a restart without a registered Go type.
	unknown := &connect.ErrorDetail{Type: "example.v1.Unknown", Value: []byte{8, 1}}
	rejection := connect.NewError(connect.CodeInvalidArgument, "invalid email").WithDetail(detail).WithDetail(unknown)
	for i := range 2 {
		app := urdr.New(another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		command := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId,
			func(_ Account, _ context.Context, _ *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
				return nil, rejection
			}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId))
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		_, err := command.Execute(t.Context(), withID(openReq("1", "taken"), "details"))
		var got *connect.Error
		if !errors.As(err, &got) {
			t.Fatalf("error = %v", err)
		}
		if got.Code() != rejection.Code() || got.Message() != rejection.Message() || len(got.Details()) != 2 {
			t.Fatalf("attempt %d: error = %v, details = %v", i, got, got.Details())
		}
		for j, want := range rejection.Details() {
			if got.Details()[j].Type != want.Type || string(got.Details()[j].Value) != string(want.Value) {
				t.Errorf("detail %d = %v, want %v", j, got.Details()[j], want)
			}
		}
	}
}

func TestCommandIDRejectsChangedPayload(t *testing.T) {
	accountApps(t, testCommandIDRejectsChangedPayload)
}

func testCommandIDRejectsChangedPayload(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.deposit.Execute(t.Context(), withID(depositReq("1", 10), "immutable")); err != nil {
		t.Fatal(err)
	}
	_, err := f.deposit.Execute(t.Context(), withID(depositReq("1", 20), "immutable"))
	wantCode(t, err, connect.CodeInvalidArgument)
	if got := countEvents(t, f.db); got != 1 {
		t.Errorf("events = %d, want 1", got)
	}
}
