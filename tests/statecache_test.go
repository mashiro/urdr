package urdr_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// anotherProcess is a second App on the fixture's database, as another
// process of the application would be, with its own state cache.
func (f *fixture) anotherProcess() *fixture {
	if f.cell != nil {
		other := accountFixture(f.db, nil, urdr.ConnectClient(f.cell))
		other.cell = f.cell
		return other
	}
	return newFixtureFor(f.db, f.another)
}

func deposit(t *testing.T, f *fixture, id string, amount int64) urdr.Result[Account] {
	t.Helper()
	res, err := f.deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: id, Amount: amount}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// cachedCommands returns the urdr.cached attribute of each command span,
// in the order they ended.
func cachedCommands(spans *tracetest.SpanRecorder) []bool {
	var cached []bool
	for _, s := range spans.Ended() {
		if strings.HasPrefix(s.Name(), "urdr.command ") {
			cached = append(cached, attr(s, "urdr.cached").AsBool())
		}
	}
	return cached
}

func TestACommandDecidesOnTheEventsTheAppKeeps(t *testing.T) {
	t.Parallel()
	tr := newTraced(t)
	tr.migrate(t)
	ctx := context.Background()
	opened, err := tr.open.Execute(ctx, openReq("", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	deposit(t, tr.fixture, opened.ID, 10)
	res := deposit(t, tr.fixture, opened.ID, 5)
	if res.Version != 3 || res.State.Balance != 15 {
		t.Errorf("after two deposits: version %d, balance %d; want 3 and 15", res.Version, res.State.Balance)
	}
	// The new account's id was made up, so it had no events to read; the
	// deposits read the events the first commands appended.
	if got := cachedCommands(tr.spans); len(got) != 3 || !got[0] || !got[1] || !got[2] {
		t.Errorf("urdr.cached of the commands = %v, want all true", got)
	}
}

func TestACommandReadsTheStreamWhenTheAppKeepsNoEvents(t *testing.T) {
	t.Parallel()
	for _, limit := range []int64{0, 1} {
		_, open := testStore(t)
		spans := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
		app := urdr.New(open(), urdr.WithStateCache(limit), urdr.WithExtensions(func(x *urdr.Extender) {
			x.TracerProvider(tp)
		}))
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
		if err := app.Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			res, err := deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: "1", Amount: 1}.Build())
			if err != nil {
				t.Fatal(err)
			}
			if res.State.Balance != int64(res.Version) {
				t.Errorf("limit %d: version %d has balance %d", limit, res.Version, res.State.Balance)
			}
		}
		// A limit of one byte keeps no stream: each is over an eighth of it.
		if got := cachedCommands(spans); len(got) != 2 || got[0] || got[1] {
			t.Errorf("limit %d: urdr.cached of the commands = %v, want all false", limit, got)
		}
	}
}

func TestACommandOnAStreamAnotherProcessAppendedToIsDecidedAgain(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 5)
	// This process keeps the stream at version 1: appending at version 2
	// fails, and the deposit is decided again on what the database holds.
	res := deposit(t, f, "1", 1)
	if res.Version != 3 || res.State.Balance != 16 {
		t.Errorf("version %d, balance %d; want 3 and 16", res.Version, res.State.Balance)
	}
	if b := f.balance(t, "1"); b != 16 {
		t.Errorf("balance projected = %d, want 16", b)
	}
}

func TestARejectionOnAStaleStateIsDecidedAgainOnTheDatabase(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 100)
	// The balance this process keeps is too low for the withdrawal; the
	// database's is not.
	res, err := f.withdraw.Execute(t.Context(), testv1.WithdrawRequest_builder{AccountId: "1", Amount: 50, CommandId: "w"}.Build())
	if err != nil {
		t.Fatalf("withdrawal rejected on a stale state: %v", err)
	}
	if res.Version != 3 || res.State.Balance != 60 {
		t.Errorf("version %d, balance %d; want 3 and 60", res.Version, res.State.Balance)
	}
}

func TestTheExpectedVersionIsTheDatabasesNotTheKeptOne(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 5)
	res, err := f.withdraw.Execute(t.Context(), testv1.WithdrawRequest_builder{AccountId: "1", Amount: 1, ExpectedVersion: 2}.Build())
	if err != nil {
		t.Fatalf("a withdrawal expecting the stream's version: %v", err)
	}
	if res.Version != 3 {
		t.Errorf("version %d, want 3", res.Version)
	}
}

func TestADecisionWithoutEventsIsMadeOnTheDatabasesState(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	noop := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			return nil, nil
		})
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 5)
	res, err := noop.Execute(t.Context(), testv1.NoopRequest_builder{AccountId: "1"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.Version != 2 || res.State.Balance != 15 {
		t.Errorf("version %d, balance %d; want 2 and 15", res.Version, res.State.Balance)
	}
}

func TestACommandOnADeletedStreamIsRefused(t *testing.T) {
	accountApps(t, testACommandOnADeletedStreamIsRefused)
}

func testACommandOnADeletedStreamIsRefused(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 5)
	if err := other.accounts.Delete(t.Context(), "1"); err != nil {
		t.Fatal(err)
	}
	if err := f.accounts.Delete(t.Context(), "2"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"1", "2"} {
		_, err := f.deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: id, Amount: 1}.Build())
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("deposit on deleted %s: %v, want FailedPrecondition", id, err)
		}
	}
}

func TestAnErrorOnAStaleStateIsDecidedAgainOnTheDatabase(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	// Fails, as an outage would, until the account is open: a retry must
	// see the account another process opened.
	needsOpen := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			if !a.Open {
				return nil, connect.NewError(connect.CodeUnavailable, "not open yet")
			}
			return a.Deposit(ctx, testv1.DepositRequest_builder{Amount: 1}.Build())
		})
	other := f.anotherProcess()
	req := testv1.NoopRequest_builder{AccountId: "1"}.Build()
	if _, err := needsOpen.Execute(t.Context(), req); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("before the account is open: %v, want Unavailable", err)
	}
	if _, err := other.open.Execute(t.Context(), openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	res, err := needsOpen.Execute(t.Context(), req)
	if err != nil {
		t.Fatalf("after another process opened the account: %v", err)
	}
	if res.Version != 2 {
		t.Errorf("version %d, want 2", res.Version)
	}
}

func TestAStaleStateIsNotALostRace(t *testing.T) {
	t.Parallel()
	f := newFixture(t, urdr.WithMaxAttempts(1))
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "1", 10)
	deposit(t, other, "1", 5)
	// One attempt is all there is, and the stale state does not use it.
	if res := deposit(t, f, "1", 1); res.Version != 3 || res.State.Balance != 16 {
		t.Errorf("version %d, balance %d; want 3 and 16", res.Version, res.State.Balance)
	}
}

func TestACommandOnTwoStreamsKeepsBothAndChecksTheOneWithoutEvents(t *testing.T) {
	accountApps(t, testACommandOnTwoStreamsKeepsBothAndChecksTheOneWithoutEvents)
}

func testACommandOnTwoStreamsKeepsBothAndChecksTheOneWithoutEvents(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	move := newTransfer(f)
	other := f.anotherProcess()
	deposit(t, f, "a", 10)
	deposit(t, f, "b", 10)
	res, err := move.Execute(t.Context(), transferReq("a", "b", 3))
	if err != nil {
		t.Fatal(err)
	}
	if res.Versions[0] != 2 || res.Versions[1] != 2 {
		t.Fatalf("versions %v, want [2 2]", res.Versions)
	}
	// Both streams' events were kept: another process's deposit to b is
	// found when appending to both.
	deposit(t, other, "b", 100)
	res, err = move.Execute(t.Context(), transferReq("a", "b", 1))
	if err != nil {
		t.Fatal(err)
	}
	if res.Versions[0] != 3 || res.Versions[1] != 4 || res.State.B.Balance != 114 {
		t.Errorf("versions %v, b's balance %d; want [3 4] and 114", res.Versions, res.State.B.Balance)
	}
	// In a third process, a command deciding events for a only is decided
	// on b's state in the database, which another process changed after
	// this one kept it.
	third := f.anotherProcess()
	onlyA := urdr.NewCommand2(third.accounts, (*testv1.TransferRequest).GetFromId, third.accounts, (*testv1.TransferRequest).GetToId,
		func(s urdr.Both[Account, Account], ctx context.Context, cmd *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
			if s.B.Balance < 1000 {
				return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "b is too poor")
			}
			withdrawn, err := s.A.Withdraw(ctx, testv1.WithdrawRequest_builder{Amount: cmd.GetAmount()}.Build())
			return withdrawn, nil, err
		})
	deposit(t, third, "a", 1)
	deposit(t, third, "b", 1)
	deposit(t, other, "b", 1000)
	res, err = onlyA.Execute(t.Context(), testv1.TransferRequest_builder{FromId: "a", ToId: "b", Amount: 1}.Build())
	if err != nil {
		t.Fatalf("decided on b's stale state: %v", err)
	}
	if res.Versions[0] != 5 || res.Versions[1] != 6 {
		t.Errorf("versions %v, want [5 6]", res.Versions)
	}
}

func TestConcurrentCommandsOnAKeptStreamAddUp(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	deposit(t, f, "1", 1)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 5 {
				if _, err := f.deposit.Execute(t.Context(), testv1.DepositRequest_builder{AccountId: "1", Amount: 1}.Build()); err != nil &&
					connect.CodeOf(err) != connect.CodeAborted {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	res := deposit(t, f, "1", 1)
	if res.State.Balance != int64(res.Version) {
		t.Errorf("version %d has balance %d", res.Version, res.State.Balance)
	}
	if b := f.balance(t, "1"); b != res.State.Balance {
		t.Errorf("balance projected = %d, the state's %d", b, res.State.Balance)
	}
}

func TestCommandsRefreshStreamsKnownToHaveOtherWriters(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	decisions := 0
	counted := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			decisions++
			return a.Deposit(ctx, testv1.DepositRequest_builder{Amount: 1}.Build())
		})
	f.migrate(t)
	other := f.anotherProcess()
	deposit(t, f, "shared", 10)
	deposit(t, other, "shared", 5)
	req := testv1.NoopRequest_builder{AccountId: "shared"}.Build()
	if _, err := counted.Execute(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	// The first conflict teaches this process that the cached stream is shared.
	deposit(t, other, "shared", 5)
	decisions = 0
	res, err := counted.Execute(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if decisions != 1 {
		t.Errorf("decided %d times on a known shared stream, want once", decisions)
	}
	if res.Version != 5 || res.State.Balance != 22 {
		t.Errorf("version %d balance %d, want 5 and 22", res.Version, res.State.Balance)
	}
}

// A stream another process wrote once is not read before every command for
// good: after three commands in a row found nothing new, commands decide on
// the kept state again, until the append tells that the other process wrote.
func TestCommandsStopRefreshingAStreamTheOtherWriterLeft(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	decisions := 0
	counted := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(a Account, ctx context.Context, _ *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			decisions++
			return a.Deposit(ctx, testv1.DepositRequest_builder{Amount: 1}.Build())
		})
	f.migrate(t)
	other := f.anotherProcess()
	req := testv1.NoopRequest_builder{AccountId: "shared"}.Build()
	run := func() (urdr.Result[Account], int) {
		t.Helper()
		decisions = 0
		res, err := counted.Execute(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		return res, decisions
	}
	deposit(t, f, "shared", 10)
	deposit(t, other, "shared", 5)
	// Decided twice: on the kept state, which the append refuses, and on the
	// database's. The stream is known to have another writer from here.
	if _, n := run(); n != 2 {
		t.Fatalf("decided %d times on a stream another process wrote, want twice", n)
	}
	// While the other process keeps writing, every command reads first and
	// decides once.
	for range 4 {
		deposit(t, other, "shared", 5)
		if _, n := run(); n != 1 {
			t.Fatalf("decided %d times on a known shared stream, want once", n)
		}
	}
	// Three commands that read nothing new, and the stream counts as this
	// process's again: the next command decides on the kept state, which the
	// other process's write makes stale.
	for range 3 {
		if _, n := run(); n != 1 {
			t.Fatalf("decided %d times with no other writer, want once", n)
		}
	}
	deposit(t, other, "shared", 5)
	res, n := run()
	if n != 2 {
		t.Errorf("decided %d times after three commands found nothing new and the other process wrote, want twice", n)
	}
	if want := int64(10 + 5 + 1 + 4*6 + 3 + 5 + 1); res.State.Balance != want {
		t.Errorf("balance = %d, want %d", res.State.Balance, want)
	}
	// And it is known to be shared again.
	deposit(t, other, "shared", 5)
	if _, n := run(); n != 1 {
		t.Errorf("decided %d times on a stream found shared again, want once", n)
	}
}
