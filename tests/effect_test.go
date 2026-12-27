package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

func answer(ctx context.Context, answers <-chan error) error {
	select {
	case err := <-answers:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestAnActionAsksAnotherApplication has a handler call the RPC of another
// application, with the ID of the effect in the request. The first response is
// lost. The next run has the same ID, so the command runs once.
func TestAnActionAsksAnotherApplication(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	deposit := testv1.RespondAccountServiceDeposit(dst.deposit)
	var calls atomic.Int32
	action := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(10*time.Millisecond))
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		req := depositReq("target", e.GetAmount())
		req.SetCommandId(a.Effect("credit"))
		_, err := deposit(ctx, req)
		if calls.Add(1) == 1 && err == nil {
			return errNoResponse
		}
		return err
	})
	src.migrate(t)
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, src.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if n := dst.balance(t, "target"); n != 7 || calls.Load() != 2 {
		t.Errorf("the target has %d after %d calls, want 7 after 2", n, calls.Load())
	}
}

// TestOneHandlerSendsOneEffect sends two commands under one name in one run. The
// second would silently get the decision about the first.
func TestOneHandlerSendsOneEffect(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	second := make(chan error, 1)
	action := urdr.NewAction(f.app, "payments")
	urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
		if a.ID != "source" {
			return nil
		}
		if err := f.deposit.SendAccepted(ctx, a, "credit", depositReq("target", 1)); err != nil {
			return err
		}
		second <- f.deposit.SendAccepted(ctx, a, "credit", depositReq("target", 2))
		return nil
	})
	f.migrate(t)
	cmd, err := f.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, f.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if err := <-second; connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a second send under one name = %v, want FailedPrecondition", err)
	}
}

// TestAResumedActionGoesOnAfterARestore has an Action that chooses and sends. It
// failed for one event before the restore, and did not begin with another one.
// Once an operator resumes it, both are done, and each sends once.
func TestAResumedActionGoesOnAfterARestore(t *testing.T) {
	t.Parallel()
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := awaitCtx(t)
		answers := make(chan error, 2)
		paying := func(f *fixture, end error) *urdr.Action {
			action := urdr.NewAction(f.app, "payments")
			urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				if a.ID != "source" {
					return nil
				}
				target, err := urdr.StepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) { return depositReq("target", e.GetAmount()), nil })
				if err == nil {
					err = f.deposit.SendAccepted(ctx, a, "credit", target)
				}
				if err == nil && end != nil {
					err = end
				}
				answers <- err
				if err != nil {
					<-ctx.Done()
				}
				return err
			})
			f.migrate(t)
			return action
		}
		failed := errors.New("failed after the send")
		paying(r.fixture, failed)
		if _, err := r.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
			t.Fatal(err)
		}
		stop := run(t, r.app)
		if err := answer(ctx, answers); !errors.Is(err, failed) {
			t.Fatalf("the first run: %v", err)
		}
		stop()
		if _, err := r.deposit.Execute(ctx, depositReq("source", 5)); err != nil {
			t.Fatal(err)
		}

		after := r.reopen()
		action := paying(after, nil)
		if err := ops.Resume(ctx, action); err != nil {
			t.Fatal(err)
		}
		run(t, after.app)
		for range 2 {
			if err := answer(ctx, answers); err != nil {
				t.Fatal(err, action.Err())
			}
		}
		urdrtest.Settle(t, after.app)
		if n := after.balance(t, "target"); n != 12 {
			t.Errorf("the target has %d, want 12", n)
		}
	})
}
