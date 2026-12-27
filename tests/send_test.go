package urdr_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// The names tell the sends of an event apart, not their order. A retry that
// sends in another order repeats none of them.
func TestSendsKeepTheirIdentityInAnyOrder(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	var tries atomic.Int32
	urdr.On(bonus, f.accounts, (*testv1.AccountEvent).GetOpened, "bonus",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			sends := []func() error{
				func() error { return f.deposit.SendAccepted(ctx, a, "welcome", depositReq(a.ID, 1)) },
				func() error { return f.deposit.SendAccepted(ctx, a, "referral", depositReq(a.ID, 20)) },
				func() error { _, _, err := f.deposit.SendItem(ctx, a, "gift", "", depositReq(a.ID, 300)); return err },
				func() error { _, _, err := f.deposit.SendItem(ctx, a, "gift", "x", depositReq(a.ID, 4000)); return err },
			}
			first := tries.Add(1) == 1
			if !first {
				slices.Reverse(sends)
			}
			for _, send := range sends {
				if err := send(); err != nil {
					return err
				}
			}
			if first {
				return errors.New("stopped after the sends")
			}
			return nil
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bonus.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if n, got := tries.Load(), f.balance(t, "1"); n != 2 || got != 4321 {
		t.Errorf("balance = %d after %d runs, want 4321 after 2", got, n)
	}
}

// One name stands for one command of the event. A second one in the same run
// fails, also of another command, instead of getting the outcome of the first.
// Another request on a retry gets that outcome.
func TestASendRefusesASecondCommandUnderItsName(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	var tries atomic.Int32
	errs := make(chan error, 3)
	urdr.On(bonus, f.accounts, (*testv1.AccountEvent).GetOpened, "bonus",
		func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
			switch tries.Add(1) {
			case 1:
				if err := f.deposit.SendAccepted(ctx, a, "welcome", depositReq(a.ID, 1)); err != nil {
					return err
				}
				err := f.deposit.SendAccepted(ctx, a, "welcome", depositReq(a.ID, 1))
				errs <- err
				errs <- f.withdraw.SendAccepted(ctx, a, "welcome", testv1.WithdrawRequest_builder{AccountId: a.ID, Amount: 1}.Build())
				return err
			}
			err := f.deposit.SendAccepted(ctx, a, "welcome", depositReq(a.ID, 20))
			errs <- err
			return err
		})
	f.migrate(t)
	urdrtest.Run(t, f.app)
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bonus.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	wantCode(t, <-errs, connect.CodeFailedPrecondition)
	wantCode(t, <-errs, connect.CodeFailedPrecondition)
	if err := <-errs; err != nil {
		t.Errorf("another request on a retry: %v", err)
	}
	if got := f.balance(t, "1"); got != 1 {
		t.Errorf("balance = %d, want the first deposit alone", got)
	}
}

// A handler of another processing ID, with the same names, sends its own.
func TestSendsBelongToTheirProcessingID(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	for i, id := range []string{"welcome", "referral"} {
		urdr.On(bonus, f.accounts, (*testv1.AccountEvent).GetOpened, id,
			func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
				return f.deposit.SendAccepted(ctx, a, "deposit", depositReq(a.ID, int64(i)+1))
			})
	}
	f.migrate(t)
	urdrtest.Run(t, f.app)
	res, err := f.open.Execute(ctx, openReq("1", "a@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bonus.Await(ctx, res.Token); err != nil {
		t.Fatal(err)
	}
	if got := f.balance(t, "1"); got != 3 {
		t.Errorf("balance = %d, want 3 from both handlers", got)
	}
}

func TestASendNeedsTheContextOfAHandler(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	defer func() {
		if v, _ := recover().(string); v != "urdr: an effect needs the ActionContext of an Action's handler (urdrtest.React runs a handler in a test)" {
			t.Errorf("panic = %q", v)
		}
	}()
	_ = f.deposit.SendAccepted(t.Context(), urdr.ActionContext{}, "deposit", depositReq("1", 1))
}

// A name can come from the event, so a bad one fails the event and not the
// process.
func TestASendRefusesAnInvalidName(t *testing.T) {
	t.Parallel()
	bonus, accounts := actionOn("bonus")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	var errs []error
	urdr.On(bonus, accounts, (*testv1.AccountEvent).GetOpened, "bonus", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
		for _, name := range []string{"", strings.Repeat("x", 10_000)} {
			errs = append(errs, deposit.SendAccepted(ctx, a, name, depositReq(a.ID, 1)))
		}
		return nil
	})
	urdrtest.React(t, bonus, accounts, accountEvent("1", opened))
	if len(errs) != 2 {
		t.Fatal(errs)
	}
	for _, err := range errs {
		wantCode(t, err, connect.CodeInvalidArgument)
	}
}
