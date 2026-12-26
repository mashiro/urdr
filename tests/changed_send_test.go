package urdr_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// sendingRelease is a release of an application whose Action sends a command for
// each opened account.
type sendingRelease struct {
	*fixture
	savings  *urdr.Command[Account, *testv1.LimitedDepositRequest]
	transfer *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest]
	bonus    *urdr.Action
}

// sentResult is what of the Result does not depend on the command's state, and
// the balance in the state.
type sentResult struct {
	id       string
	version  uint64
	adopted  bool
	command  string
	balance  int64
	rejected connect.Code
}

func sentBy[S any](res urdr.Result[S], rejected *connect.Error, balance int64) sentResult {
	out := sentResult{id: res.Type + "/" + res.ID, version: res.Version, adopted: res.Adopted, command: res.Decision.GetOperation(), balance: balance}
	if rejected != nil {
		out.rejected = rejected.Code()
	}
	return out
}

type sender func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) (sentResult, error)

func sendDeposit(id string, amount int64) sender {
	return func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) (sentResult, error) {
		res, rejected, err := r.deposit.Send(ctx, a, "welcome", depositReq(id, amount))
		return sentBy(res, rejected, res.State.Balance), err
	}
}

func sendWithdrawal(id string, amount int64) sender {
	return func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) (sentResult, error) {
		res, rejected, err := r.withdraw.Send(ctx, a, "welcome", testv1.WithdrawRequest_builder{AccountId: id, Amount: amount}.Build())
		return sentBy(res, rejected, res.State.Balance), err
	}
}

func sendTransfer(from, to string, amount int64) sender {
	return func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) (sentResult, error) {
		res, rejected, err := r.transfer.Send(ctx, a, "welcome", transferReq(from, to, amount))
		return sentBy(res, rejected, res.State.A.Balance), err
	}
}

func sendSaving(id string, amount int64) sender {
	return func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) (sentResult, error) {
		res, rejected, err := r.savings.Send(ctx, a, "welcome", testv1.LimitedDepositRequest_builder{AccountId: id, Amount: amount}.Build())
		return sentBy(res, rejected, res.State.Balance), err
	}
}

func newSendingRelease(f *fixture, handle func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error) *sendingRelease {
	savings := urdr.NewStream[Account, *testv1.AccountEvent](f.app, "savings")
	r := &sendingRelease{fixture: f, transfer: newTransfer(f), bonus: urdr.NewAction(f.app, "bonus")}
	r.savings = urdr.NewCommand(savings, (*testv1.LimitedDepositRequest).GetAccountId, func(_ Account, _ context.Context, cmd *testv1.LimitedDepositRequest) ([]*testv1.AccountEvent, error) {
		return urdr.Events(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build()}.Build()), nil
	}, urdr.WithoutAuthorization)
	urdr.On(r.bonus, f.accounts, (*testv1.AccountEvent).GetOpened, "bonus",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error { return handle(ctx, r, a) })
	return r
}

// TestAReleaseThatChangesASendRepeatsNone stops a release after its send and
// before the event is done. The next release handles the event again and makes
// another request for the same send, as it may after any change of the handler.
// The send was decided, so it counts and the event goes on.
func TestAReleaseThatChangesASendRepeatsNone(t *testing.T) {
	t.Parallel()
	const deposit, withdraw = "urdrtest.v1.DepositRequest", "urdrtest.v1.WithdrawRequest"
	one := sentResult{id: "account/1", version: 2, command: deposit, balance: 1}
	adopted := one
	adopted.adopted = true
	stateless := adopted
	stateless.balance = 0
	refused := sentResult{id: "account/1", version: 1, adopted: true, command: withdraw, rejected: connect.CodeFailedPrecondition}
	saved := sentResult{id: "savings/9", version: 1, adopted: true, command: "urdrtest.v1.LimitedDepositRequest"}
	pair := sentResult{id: "account/8", version: 2, adopted: true, command: "urdrtest.v1.TransferRequest", balance: 0}
	for name, c := range map[string]struct {
		former, next sender
		want         sentResult
		// balance is that of the account "1" in the end.
		balance int64
	}{
		"nothing":               {sendDeposit("1", 1), sendDeposit("1", 1), one, 1},
		"another amount":        {sendDeposit("1", 1), sendDeposit("1", 20), adopted, 1},
		"another stream":        {sendDeposit("1", 1), sendDeposit("2", 1), adopted, 1},
		"both":                  {sendDeposit("1", 1), sendDeposit("2", 20), adopted, 1},
		"another command":       {sendDeposit("1", 1), sendWithdrawal("1", 1), adopted, 1},
		"another type":          {sendDeposit("1", 1), sendSaving("1", 1), stateless, 1},
		"two streams":           {sendDeposit("1", 1), sendTransfer("1", "2", 1), stateless, 1},
		"one stream twice":      {sendDeposit("1", 1), sendTransfer("1", "1", 1), stateless, 1},
		"no stream":             {sendDeposit("1", 1), sendDeposit("", 1), adopted, 1},
		"a bad stream":          {sendDeposit("1", 1), sendDeposit("a\x00b", 1), adopted, 1},
		"one stream":            {sendTransfer("8", "2", 5), sendDeposit("2", 1), pair, 0},
		"a former type":         {sendSaving("9", 1), sendDeposit("1", 1), saved, 0},
		"a rejection":           {sendWithdrawal("1", 1), sendWithdrawal("2", 0), refused, 0},
		"a rejected command":    {sendWithdrawal("1", 1), sendDeposit("1", 1), refused, 0},
		"a rejection elsewhere": {sendWithdrawal("1", 1), sendSaving("1", 1), refused, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			delivered := make(chan struct{})
			former := newSendingRelease(newFixture(t), func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error {
				res, err := c.former(ctx, r, a)
				if err != nil || res.adopted {
					t.Errorf("the send of the former release = %+v, %v", res, err)
				}
				close(delivered)
				<-ctx.Done()
				return ctx.Err()
			})
			former.migrate(t)
			if _, err := former.deposit.Execute(ctx, depositReq("8", 5)); err != nil {
				t.Fatal(err)
			}
			opened, err := former.open.Execute(ctx, openReq("1", "a@example.com"))
			if err != nil {
				t.Fatal(err)
			}
			runCtx, stop := context.WithCancel(ctx)
			ended := make(chan struct{})
			go func() { defer close(ended); former.app.Run(runCtx) }()
			<-delivered
			stop()
			<-ended

			after := newSendingRelease(newFixtureFor(former.db, former.another), func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error {
				res, err := c.next(ctx, r, a)
				if err != nil {
					t.Errorf("the send of the next release: %v", err)
				}
				if res != c.want {
					t.Errorf("the send of the next release = %+v, want %+v", res, c.want)
				}
				return nil
			})
			urdrtest.Run(t, after.app)
			if err := after.bonus.Await(ctx, opened.Token); err != nil {
				t.Fatal(err)
			}
			if first := after.balance(t, "1"); first != c.balance {
				t.Errorf("the balance is %d, want %d from the former release alone", first, c.balance)
			}
			if second, want := after.balance(t, "2"), map[bool]int64{true: 5}[name == "one stream"]; second != want {
				t.Errorf("the balance of the other account is %d, want %d", second, want)
			}
		})
	}
}

// TestSendAcceptedNamesAnAdoptedRejection corrects a send whose former command
// was rejected. The rejection stays, so the handler has to learn whose it is.
func TestSendAcceptedNamesAnAdoptedRejection(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	runs, seen := 0, make(chan error, 1)
	r := newSendingRelease(f, func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error {
		if runs++; runs == 1 {
			if _, rejected, err := r.withdraw.Send(ctx, a, "welcome", testv1.WithdrawRequest_builder{AccountId: "1", Amount: 1}.Build()); rejected == nil {
				t.Errorf("the withdrawal: %v, want a rejection", err)
			}
			return errors.New("stop here")
		}
		seen <- r.deposit.SendAccepted(ctx, a, "welcome", depositReq("1", 1))
		// Another name is another effect.
		return r.deposit.SendAccepted(ctx, a, "welcome-2", depositReq("1", 1))
	})
	r.migrate(t)
	opened, err := r.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, r.app)
	if err := r.bonus.Await(ctx, opened.Token); err != nil {
		t.Fatal(err)
	}
	err = <-seen
	if ce := new(connect.Error); !errors.As(err, &ce) || ce.Code() != connect.CodeFailedPrecondition {
		t.Errorf("the corrected send = %v, want the rejection", err)
	}
	for _, name := range []string{"urdrtest.v1.DepositRequest", "urdrtest.v1.WithdrawRequest", `"welcome"`} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("the error %q does not name %s", err, name)
		}
	}
	if got := r.balance(t, "1"); got != 1 {
		t.Errorf("the balance is %d, want 1 from the send under a new name", got)
	}
}

// TestASendIsNotRepeatedAfterTheRetention has an event that waits for longer than
// the Cell keeps the outcomes of commands. The send that was decided for it
// counts until the event is done.
func TestASendIsNotRepeatedAfterTheRetention(t *testing.T) {
	t.Parallel()
	const retention = 10 * time.Second // The shortest that every Cell has.
	for name, send := range map[string][2]sender{
		"the same request": {sendDeposit("same", 1), sendDeposit("same", 1)},
		"another request":  {sendDeposit("first", 1), sendDeposit("second", 1)},
		"a pair":           {sendTransfer("8", "to", 1), sendTransfer("8", "to", 1)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			pool, c, reopen, _ := openDatabase(t, 2, retention, 0)
			first := make(chan sentResult, 1)
			former := newSendingRelease(newFixtureFor(pool, func() urdr.Cell { return c }), func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error {
				res, err := send[0](ctx, r, a)
				if err != nil {
					t.Error(err)
				}
				first <- res
				<-ctx.Done()
				return ctx.Err()
			})
			former.migrate(t)
			if _, err := former.deposit.Execute(ctx, depositReq("8", 5)); err != nil {
				t.Fatal(err)
			}
			opened, err := former.open.Execute(ctx, openReq(name, name))
			if err != nil {
				t.Fatal(err)
			}
			stop := run(t, former.app)
			decided := <-first
			stop()

			// FoundationDB keeps the time in whole seconds.
			time.Sleep(retention + 1100*time.Millisecond)
			again, err := reopen(retention)
			if err != nil {
				t.Fatal(err)
			}
			after := newSendingRelease(newFixtureFor(pool, func() urdr.Cell { return again }), func(ctx context.Context, r *sendingRelease, a urdr.ActionContext) error {
				res, err := send[1](ctx, r, a)
				if err != nil || res.id != decided.id || res.version != decided.version {
					t.Errorf("the send after the retention = %+v, %v, want the outcome %+v", res, err, decided)
				}
				return nil
			})
			urdrtest.Run(t, after.app)
			if err := after.bonus.Await(ctx, opened.Token); err != nil {
				t.Fatal(err)
			}
		})
	}
}
