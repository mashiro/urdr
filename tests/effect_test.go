package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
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
func trackedDeposit(c urdrv1connect.CommandServiceClient) *urdr.RemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse] {
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]("bank", urdrtestv1connect.AccountServiceDepositProcedure, c, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
}
func TestActionFindsTheDecisionAfterRestart(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	failed := make(chan error, 1)
	first := urdr.NewAction(src.app, "payments")
	urdr.On(first, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		_, err := trackedDeposit(calls).SendAction(ctx, a, "credit", depositReq("target", e.GetAmount()))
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
	second := urdr.NewAction(again.app, "payments")
	urdr.On(second, again.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		remote := trackedDeposit(calls)
		if _, err := remote.SendAction(ctx, a, "credit", depositReq("changed", e.GetAmount())); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			return errors.New("another target was not refused")
		}
		for range 2 {
			d, err := remote.SendAction(ctx, a, "credit", depositReq("target", e.GetAmount()))
			if err != nil {
				return err
			}
			if d.GetCommandId() != a.Effect("credit") || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
				return errors.New("wrong decision")
			}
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
	remote := trackedDeposit(calls)
	var deliveries atomic.Int32
	action := urdr.NewAction(src.app, "payments")
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		n := deliveries.Add(1)
		d, err := remote.SendActionItem(ctx, a, "credit", "", depositReq("target", e.GetAmount()))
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
	remote := trackedDeposit(calls)
	action := urdr.NewAction(src.app, "payments")
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		for range 2 {
			d, err := remote.SendAction(ctx, a, "credit", depositReq("target", -1))
			if err != nil {
				return err
			}
			if d.GetOutcome() != v.Decision_OUTCOME_REJECTED || d.GetCommandId() != a.Effect("credit") {
				t.Errorf("unexpected rejection %v", d)
			}
		}
		d, err := remote.SendActionItem(ctx, a, "credit", "", depositReq("target", e.GetAmount()))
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
