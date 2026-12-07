package urdr_test

import (
	"context"
	"strings"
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
