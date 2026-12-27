package urdr_test

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/decision"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

var errNoResponse = connect.NewError(connect.CodeUnavailable, "the response was lost")

func wantReason(t *testing.T, err error, reason urdr.Reason) {
	t.Helper()
	if got := urdr.ReasonOf(err); got != reason {
		t.Fatalf("err = %v with the reason %q, want %q", err, got, reason)
	}
}

func wantEvents(t *testing.T, f *fixture, want int, after string) {
	t.Helper()
	if got := countEvents(t, f.cell); got != want {
		t.Errorf("%d events after %s, want %d", got, after, want)
	}
}

// TestOneCodeForTwoRefusals sends two refused commands again with the same IDs.
// Both have the code AlreadyExists. The rejection of the handler is recorded and
// stays. The conflict of a unique claim is not, and the command goes through once
// the value is free.
func TestOneCodeForTwoRefusals(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, another := testStore(t)
	f := &fixture{db: db, cell: another(), another: another}
	f.app = urdr.New(f.cell)
	f.accounts = testv1.NewAccountStream[Account](f.app)
	f.deposit = testv1.NewAccountServiceDepositCommand(f.accounts, Account.Deposit)
	urdr.ClaimUnique(urdr.NewUnique(f.app, "email"), f.accounts, func(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
		if e.Event.HasOpened() {
			tx.Claim(e.Event.GetOpened().GetEmail())
		} else {
			tx.ReleaseAll()
		}
	})
	create := urdr.NewCommand(f.accounts, (*testv1.OpenRequest).GetAccountId, func(a Account, ctx context.Context, r *testv1.OpenRequest) ([]*testv1.AccountEvent, error) {
		if a.Open && a.Balance == 0 {
			return nil, connect.NewError(connect.CodeAlreadyExists, "the account is open")
		}
		return urdr.Events(testv1.Opened_builder{Email: r.GetEmail()}.AccountEvent()), nil
	}, urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId))
	f.migrate(t)
	if _, err := create.Execute(ctx, openWith("a", "first", "one@example.com")); err != nil {
		t.Fatal(err)
	}
	rejected, conflict := openWith("a", "rejected", "two@example.com"), openWith("b", "conflict", "one@example.com")
	for range 2 {
		_, err := create.Execute(ctx, rejected)
		wantCode(t, err, connect.CodeAlreadyExists)
		_, err = create.Execute(ctx, conflict)
		wantCode(t, err, connect.CodeAlreadyExists)
	}
	// This frees the email and lets the handler accept.
	if _, err := f.deposit.Execute(ctx, depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	_, err := create.Execute(ctx, rejected)
	wantCode(t, err, connect.CodeAlreadyExists)
	if res, err := create.Execute(ctx, conflict); err != nil || res.Version != 1 {
		t.Errorf("the command after its conflict: %+v, %v", res, err)
	}
	wantEvents(t, f, 3, "two accounts and a deposit")
}

// TestAForeignErrorProvesNoDecision returns the rejection of another command from
// the places where an application can. Send must not take it for the outcome of
// its own command.
func TestAForeignErrorProvesNoDecision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t)
	load := urdr.NewCommandWith(f.accounts, (*testv1.LimitedDepositRequest).GetAccountId,
		func(ctx context.Context, r *testv1.LimitedDepositRequest) (int, error) {
			_, err := f.open.Execute(ctx, openWith(r.GetAccountId(), "second", ""))
			return 0, err
		},
		func(Account, context.Context, *testv1.LimitedDepositRequest, int) ([]*testv1.AccountEvent, error) {
			return nil, nil
		},
		urdr.WithCommandID((*testv1.LimitedDepositRequest).GetCommandId, (*testv1.LimitedDepositRequest).SetCommandId))
	copied := urdr.NewCommand(f.accounts, (*testv1.NoopRequest).GetAccountId,
		func(_ Account, ctx context.Context, r *testv1.NoopRequest) ([]*testv1.AccountEvent, error) {
			_, err := f.open.Execute(ctx, openWith(r.GetAccountId(), "second", ""))
			return nil, err
		},
		urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId))
	f.migrate(t)
	if _, err := f.open.Execute(ctx, openWith("a", "first", "")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.open.Execute(ctx, openWith("a", "second", "")); !decision.Rejected(err) {
		t.Fatalf("%v is no recorded rejection", err)
	}
	_, err := load.Execute(ctx, testv1.LimitedDepositRequest_builder{AccountId: "a", CommandId: "third"}.Build())
	if decision.Final(err) || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a command whose input failed: %v, want an error that is no decision", err)
	}
	// The handler makes the rejection its own.
	if _, err = copied.Execute(ctx, testv1.NoopRequest_builder{AccountId: "a", CommandId: "fourth"}.Build()); !decision.Rejected(err) {
		t.Errorf("%v is no recorded rejection", err)
	}
}

// TestARepeatAfterADeletion sends a transfer again after one of its streams was
// deleted.
func TestARepeatAfterADeletion(t *testing.T) {
	t.Parallel()
	for _, deleted := range []string{"a", "b"} {
		t.Run(deleted, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newFixture(t)
			move := newTransfer(f)
			f.migrate(t)
			if _, err := f.deposit.Execute(ctx, depositReq("a", 10)); err != nil {
				t.Fatal(err)
			}
			req := withID(transferReq("a", "b", 4), "move")
			if _, err := move.Execute(ctx, req); err != nil {
				t.Fatal(err)
			}
			if err := f.accounts.Delete(ctx, deleted); err != nil {
				t.Fatal(err)
			}
			events := countEvents(t, f.cell)
			_, err := move.Execute(ctx, req)
			wantReason(t, err, urdr.ReasonStreamDeleted)
			wantEvents(t, f, events, "the repeat")
		})
	}
}
