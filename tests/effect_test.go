package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

type loseEffectReply struct {
	urdrv1connect.CommandServiceClient
	calls   atomic.Int32
	lookups atomic.Int32
}

func (c *loseEffectReply) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	n := c.calls.Add(1)
	out, err := c.CommandServiceClient.ExecuteCommand(ctx, r)
	if n == 1 && err == nil {
		return nil, connect.NewError(connect.CodeUnavailable, "reply lost after commit")
	}
	return out, err
}
func (c *loseEffectReply) LookupCommand(ctx context.Context, r *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	c.lookups.Add(1)
	return c.CommandServiceClient.LookupCommand(ctx, r)
}
func trackedDeposit(app *urdr.App, c urdrv1connect.CommandServiceClient) *urdr.RemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse] {
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](app, "bank", urdrtestv1connect.AccountServiceDepositProcedure, c, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
}
func TestActionFindsTheDecisionAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	failed := make(chan error, 1)
	first, bank := urdr.NewAction(src.app, "payments"), trackedDeposit(src.app, calls)
	urdr.On(first, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		_, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
		failed <- err
		<-ctx.Done()
		return ctx.Err()
	})
	src.migrate(t)
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	stop := run(t, src.app)
	select {
	case err = <-failed:
	case <-ctx.Done():
		err = ctx.Err()
	}
	stop()
	if connect.CodeOf(err) != connect.CodeUnavailable || calls.calls.Load() != 1 {
		t.Fatalf("send: %v, calls %d", err, calls.calls.Load())
	}
	admin := operatorClient(t, src.app, urdr.AdminStreams(src.accounts))
	open, err := admin.ListPendingSends(ctx, v.ListPendingSendsRequest_builder{Limit: 1}.Build())
	if err != nil || len(open.GetSends()) != 1 {
		t.Fatalf("after lost reply: %v %v", open, err)
	}
	send := open.GetSends()[0]
	if send.GetSubscriber() != "payments" || send.GetProcessingId() != "pay" || send.GetPosition() == "" || send.GetName() != "credit" || send.GetDestination() != "bank" || send.GetAttempt() != 1 || send.GetKey() == "" {
		t.Fatalf("missing send details: %v", send)
	}
	again := newFixtureFor(src.db, src.another)
	second, remote := urdr.NewAction(again.app, "payments"), trackedDeposit(again.app, calls)
	urdr.On(second, again.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		d, err := remote.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
		if err != nil {
			return err
		}
		if d.GetCommandId() != a.Effect("credit") || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
			return errors.New("wrong decision")
		}
		return nil
	})
	again.migrate(t)
	urdrtest.Run(t, again.app)
	if err := second.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, second.Err())
	}
	open, err = admin.ListPendingSends(ctx, &v.ListPendingSendsRequest{})
	if err != nil || len(open.GetSends()) != 0 {
		t.Fatalf("after reconciliation: %v %v", open, err)
	}
	if calls.calls.Load() != 1 || calls.lookups.Load() != 1 {
		t.Fatalf("calls %d, lookups %d", calls.calls.Load(), calls.lookups.Load())
	}
}

// loseStart drops the Cell's reply after the attempt has become durable.
type loseStart struct {
	urdr.Cell
	lost atomic.Bool
}

func (c *loseStart) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	out, err := c.Cell.RecordEffect(ctx, r)
	if err == nil && out.GetStarted() && !c.lost.Swap(true) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost start")
	}
	return out, err
}

func TestActionRetriesALostStartBeforeAcknowledging(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	db, another := testStore(t)
	cell := &loseStart{Cell: another()}
	src := newFixtureFor(db, func() urdr.Cell { return cell })
	dst := newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	remote := trackedDeposit(src.app, calls)
	var deliveries atomic.Int32
	action := urdr.NewAction(src.app, "payments")
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		n := deliveries.Add(1)
		d, err := remote.SendItem(ctx, a, "credit", "", depositReq("target", e.GetAmount()))
		// Lose first the start reply, then the destination reply. Returning nil
		// by mistake must not advance past an unresolved send.
		if n <= 2 {
			if connect.CodeOf(err) != connect.CodeUnavailable || calls.calls.Load() != n-1 {
				t.Errorf("delivery %d: %v (%d executions)", n, err, calls.calls.Load())
			}
			return nil
		}
		if err != nil {
			return err
		}
		if d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.ItemEffect("credit", "") {
			t.Errorf("unexpected decision %v", d)
		}
		return nil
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
	if deliveries.Load() != 3 || calls.calls.Load() != 1 || calls.lookups.Load() != 2 {
		t.Fatalf("got %d deliveries, %d executions, %d lookups", deliveries.Load(), calls.calls.Load(), calls.lookups.Load())
	}
}

func TestActionKeepsARejectionApartFromAnotherItem(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	remote := trackedDeposit(src.app, calls)
	action := urdr.NewAction(src.app, "payments")
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		d, err := remote.Send(ctx, a, "credit", depositReq("target", -1))
		if err != nil {
			return err
		}
		if d.GetOutcome() != v.Decision_OUTCOME_REJECTED || d.GetCommandId() != a.Effect("credit") {
			t.Errorf("unexpected rejection %v", d)
		}
		d, err = remote.SendItem(ctx, a, "credit", "", depositReq("target", e.GetAmount()))
		if err != nil {
			return err
		}
		if d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.ItemEffect("credit", "") {
			t.Errorf("unexpected acceptance %v", d)
		}
		return nil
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
	if calls.calls.Load() != 2 || accountBalance(t, dst.cell, "target") != 7 {
		t.Fatalf("%d executions", calls.calls.Load())
	}
}

func answer(ctx context.Context, answers <-chan error) error {
	select {
	case err := <-answers:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func onlyPendingSend(t *testing.T, app *urdr.App) *v.PendingSend {
	t.Helper()
	open, err := operatorClient(t, app).ListPendingSends(t.Context(), &v.ListPendingSendsRequest{})
	if err != nil || len(open.GetSends()) != 1 {
		t.Fatalf("pending sends: %v, %v, want one", open, err)
	}
	return open.GetSends()[0]
}

// TestAResumedActionGoesOnAfterARestore has an Action that chooses and sends. It
// lost the answer for one event before the restore, and did not begin with another
// one. Once an operator resumes it, both are done, and each sends once.
func TestAResumedActionGoesOnAfterARestore(t *testing.T) {
	t.Parallel()
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := awaitCtx(t)
		dst := newFixture(t)
		dst.migrate(t)
		calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
		answers := make(chan error, 2)
		paying := func(f *fixture) *urdr.Action {
			action, bank := urdr.NewAction(f.app, "payments"), trackedDeposit(f.app, calls)
			urdr.On(action, f.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				target, err := urdr.StepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) { return depositReq("target", e.GetAmount()), nil })
				if err == nil {
					_, err = bank.Send(ctx, a, "credit", target)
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
		paying(r.fixture)
		if _, err := r.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
			t.Fatal(err)
		}
		stop := run(t, r.app)
		if err := answer(ctx, answers); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("the first send: %v", err)
		}
		stop()
		if _, err := r.deposit.Execute(ctx, depositReq("source", 5)); err != nil {
			t.Fatal(err)
		}

		after := r.reopen()
		action := paying(after)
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
		if calls.calls.Load() != 2 || accountBalance(t, dst.cell, "target") != 12 {
			t.Errorf("%d executions, and the balance is %d", calls.calls.Load(), accountBalance(t, dst.cell, "target"))
		}
	})
}

// The destination erased the stream after it had decided. Its answer has no body
// then, but proves the outcome, and the event goes on.
func TestASendFindsTheDecisionOfAnErasedStream(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	bank := trackedDeposit(src.app, calls)
	action := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(10*time.Millisecond))
	var lost atomic.Int32
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		d, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
		if err != nil {
			lost.Add(1)
			if _, err := dst.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "account", StreamId: "target"}.Build()); err != nil {
				t.Error(err)
			}
			return err
		}
		if d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.Effect("credit") {
			t.Errorf("decision %v", d)
		}
		return nil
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
	if lost.Load() != 1 || calls.calls.Load() != 1 || calls.lookups.Load() != 1 {
		t.Fatalf("%d failures, %d executions, %d lookups", lost.Load(), calls.calls.Load(), calls.lookups.Load())
	}
}

// recoveringBank loses the reply to the first command and stays down for one
// lookup.
type recoveringBank struct {
	urdrv1connect.CommandServiceClient
	accepted       bool
	sends, lookups atomic.Int32
	early          atomic.Bool
}

func (b *recoveringBank) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if b.sends.Add(1) == 1 {
		if b.accepted {
			if _, err := b.CommandServiceClient.ExecuteCommand(ctx, r); err != nil {
				return nil, err
			}
		}
		return nil, connect.NewError(connect.CodeUnavailable, "lost connection")
	}
	if b.lookups.Load() < 2 {
		b.early.Store(true)
	}
	return b.CommandServiceClient.ExecuteCommand(ctx, r)
}

func (b *recoveringBank) LookupCommand(ctx context.Context, r *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	if b.lookups.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "still down")
	}
	return b.CommandServiceClient.LookupCommand(ctx, r)
}

// After an outage a send with an unknown outcome is looked up. It is made again
// only when the destination answers that it has no decision.
func TestASendAfterAnOutageLooksUpFirst(t *testing.T) {
	t.Parallel()
	for name, accepted := range map[string]bool{"accepted": true, "missing": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			src, dst := newFixture(t), newFixture(t)
			dst.migrate(t)
			calls := &recoveringBank{CommandServiceClient: depositEndpoint(t, dst), accepted: accepted}
			bank := trackedDeposit(src.app, calls)
			action := urdr.NewAction(src.app, "payments", urdr.WithDestination(urdr.NewDestination(2, 100)))
			urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
				_, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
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
			want := int32(2)
			if accepted {
				want = 1
			}
			if calls.early.Load() || calls.sends.Load() != want || calls.lookups.Load() != 2 {
				t.Fatalf("%d sends, %d lookups, sent before a successful lookup: %v", calls.sends.Load(), calls.lookups.Load(), calls.early.Load())
			}
			if balance := accountBalance(t, dst.cell, "target"); balance != 7 {
				t.Fatalf("balance %d", balance)
			}
		})
	}
}
