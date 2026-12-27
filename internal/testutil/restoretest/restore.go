// Package restoretest checks the outcomes of commands across a new epoch of a
// database.
package restoretest

import (
	"context"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/recovery"
)

type account struct{ balance int64 }

func (a account) Apply(e *testv1.AccountEvent) account {
	a.balance += e.GetDeposited().GetAmount() - e.GetWithdrawn().GetAmount()
	return a
}

func (a account) deposit(_ context.Context, r *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
	if r.GetAmount() <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "amount must be positive")
	}
	return urdr.Events(testv1.Deposited_builder{Amount: r.GetAmount()}.AccountEvent()), nil
}

func transfer(_ urdr.Both[account, account], _ context.Context, r *testv1.TransferRequest) ([]*testv1.AccountEvent, []*testv1.AccountEvent, error) {
	return urdr.Events(testv1.Withdrawn_builder{Amount: r.GetAmount()}.AccountEvent()),
		urdr.Events(testv1.Deposited_builder{Amount: r.GetAmount()}.AccountEvent()), nil
}

type commands struct {
	accounts *urdr.Stream[account, *testv1.AccountEvent]
	deposit  *urdr.Command[account, *testv1.DepositRequest]
	transfer *urdr.Command[urdr.Both[account, account], *testv1.TransferRequest]
}

func newCommands(cell urdr.Cell) (*urdr.App, commands) {
	app := urdr.New(cell)
	accounts := urdr.NewStream[account, *testv1.AccountEvent](app, "account")
	return app, commands{accounts,
		testv1.NewAccountServiceDepositCommand(accounts, account.deposit),
		testv1.NewAccountServiceTransferCommand(accounts, accounts, transfer)}
}

// Check sends requests to a new database, starts a new epoch of it, which
// keeps all outcomes, and sends the requests again. startEpoch returns the
// Cell to go on with. When it is the same Cell, the App goes on too.
func Check(t *testing.T, cell urdr.Cell, startEpoch func() urdr.Cell) {
	t.Helper()
	ctx := t.Context()
	app, c := newCommands(cell)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	deposit := func(id, command string, amount int64) *testv1.DepositRequest {
		return testv1.DepositRequest_builder{AccountId: id, Amount: amount, CommandId: command}.Build()
	}
	accepted, rejected, unsent := deposit("a", "accepted", 5), deposit("a", "rejected", -1), deposit("unsent", "unsent", 5)
	pair := testv1.TransferRequest_builder{FromId: "a", ToId: "b", Amount: 2, CommandId: "pair"}.Build()
	one, err := c.deposit.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.deposit.Execute(ctx, rejected); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("the rejection", err)
	}
	two, err := c.transfer.Execute(ctx, pair)
	if err != nil {
		t.Fatal(err)
	}

	if after := startEpoch(); after != cell {
		app, c = newCommands(after)
		if err := app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		again, err := c.deposit.Execute(ctx, accepted)
		if err != nil || again.Token != one.Token || again.Version != one.Version {
			t.Errorf("the accepted request again: %+v, %v, want %+v", again, err, one)
		}
		if _, err = c.deposit.Execute(ctx, rejected); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("the rejected request again: %v, want the same rejection", err)
		}
		both, err := c.transfer.Execute(ctx, pair)
		if err != nil || both.Token != two.Token || !slices.Equal(both.IDs, two.IDs) || !slices.Equal(both.Versions, two.Versions) {
			t.Errorf("the request on two streams again: %+v, %v, want %+v", both, err, two)
		}
	}
	// The new epoch takes new requests.
	if res, err := c.deposit.Execute(ctx, unsent); err != nil || res.Version != 1 {
		t.Errorf("a request without an outcome: %+v, %v", res, err)
	}
	for id, want := range map[string]uint64{"a": 2, "b": 1, "unsent": 1} {
		if _, version, err := c.accounts.State(ctx, id); err != nil || version != want {
			t.Errorf("%s is at version %d, %v, want %d", id, version, err, want)
		}
	}
}

// Restart opens a new epoch after a restore that lost no writes.
func Restart(t *testing.T, s recovery.Storage) {
	t.Helper()
	ctx := t.Context()
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	if err := s.Isolate(ctx, recovery.NewEpoch()); err != nil {
		t.Fatal(err)
	}
	r, err := s.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	a := recovery.Approval{Epoch: r.Epoch, Digest: r.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range r.Questions {
		a.Evidence[q] = "no writes were lost"
	}
	if err := s.Resume(ctx, a); err != nil {
		t.Fatal(err)
	}
}
