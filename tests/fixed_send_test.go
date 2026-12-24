package urdr_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/urdrtest"
)

type depositRemote = urdr.RemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]

// fixedDeposit is trackedDeposit for the contract that the destination has now.
func fixedDeposit(t *testing.T, commands urdrv1connect.CommandServiceClient) *depositRemote {
	t.Helper()
	client := urdr.NewCommandClient[*testv1.DepositRequest, *testv1.DepositResponse](urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
	contract, err := client.Contract(t.Context(), depositReq("target", 1))
	if err != nil {
		t.Fatal(err)
	}
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]("bank", urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId, urdr.WithRemoteContract(contract))
}

// credit sends the deposited amount to the account "target".
func credit(bank *depositRemote) urdr.SendPlan[*testv1.Deposited] {
	return urdr.SendPlan[*testv1.Deposited]{
		To: []urdr.FixedDestination{bank},
		Send: func(s *urdr.FixedSends, e *testv1.Deposited) error {
			_, err := bank.SendFixed(s, "credit", depositReq("target", e.GetAmount()))
			return err
		},
	}
}

// sendState returns the entries that the sender's Cell keeps about sends.
func sendState(t *testing.T, c urdr.Cell) []string {
	t.Helper()
	var keys []string
	for j := range c.Shards() {
		for _, prefix := range []string{"effect/", "settled/", "action-step/", "step/", "outstanding/"} {
			out, err := c.ScanState(t.Context(), v.ScanStateRequest_builder{Shard: int32(j), Prefix: prefix, Limit: 100}.Build())
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range out.GetEntries() {
				keys = append(keys, e.GetKey())
			}
		}
	}
	return keys
}

func TestAFixedSendThatSucceedsLeavesNoRecord(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	bank := fixedDeposit(t, calls)
	action := urdr.NewAction(src.app, "payments")
	urdr.OnSend(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(bank))
	src.migrate(t)
	calls.calls.Store(1) // Loses no reply.
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, src.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if n := accountBalance(t, dst.cell, "target"); n != 7 || calls.calls.Load() != 2 {
		t.Fatalf("balance %d after %d calls", n, calls.calls.Load()-1)
	}
	if keys := sendState(t, src.cell); len(keys) != 0 {
		t.Fatalf("recorded %q", keys)
	}
}

func TestAFixedSendKeepsItsDecisionWhenTheRestFails(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	bank := fixedDeposit(t, calls)
	var attempts atomic.Int32
	plan := credit(bank)
	plan.Then = func(ctx context.Context, a urdr.ActionContext, s *urdr.FixedSends, e *testv1.Deposited) error {
		if d := s.Decision("credit"); d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.Effect("credit") {
			t.Errorf("decision %v", d)
		}
		if _, err := bank.SendFixed(s, "late", depositReq("target", 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("a send after the plan: %v", err)
		}
		if _, err := bank.SendAction(ctx, a, "credit", depositReq("target", 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("a tracked send under the same effect: %v", err)
		}
		if attempts.Add(1) == 1 {
			return errors.New("the rest failed")
		}
		return nil
	}
	action := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(10*time.Millisecond))
	urdr.OnSend(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", plan)
	src.migrate(t)
	calls.calls.Store(1) // Loses no reply.
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, src.app)
	if err := action.Await(ctx, cmd.Token); err != nil {
		t.Fatal(err, action.Err())
	}
	if attempts.Load() != 2 || calls.calls.Load() != 2 || accountBalance(t, dst.cell, "target") != 7 {
		t.Fatalf("%d attempts sent %d commands", attempts.Load(), calls.calls.Load()-1)
	}
	if keys := sendState(t, src.cell); len(keys) != 2 || !strings.HasPrefix(keys[0], "effect/") || !strings.HasPrefix(keys[1], "settled/") {
		t.Fatalf("recorded %q", keys)
	}
}

func TestAFixedSendIsMadeAgainAfterALostReply(t *testing.T) {
	t.Parallel()
	for _, erased := range []bool{false, true} {
		t.Run(map[bool]string{false: "kept", true: "erased"}[erased], func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			src, dst := newFixture(t), newFixture(t)
			dst.migrate(t)
			calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
			bank := fixedDeposit(t, calls)
			var ignored atomic.Int32
			var ids []string
			plan := credit(bank)
			plan.Send = func(s *urdr.FixedSends, e *testv1.Deposited) error {
				d, err := bank.SendFixed(s, "credit", depositReq("target", e.GetAmount()))
				if err != nil {
					if erased {
						if _, err := dst.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "account", StreamId: "target"}.Build()); err != nil {
							t.Error(err)
						}
					}
					ignored.Add(1)
					return nil // By mistake. The event must not pass.
				}
				ids = append(ids, d.GetCommandId())
				return nil
			}
			action := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(10*time.Millisecond))
			urdr.OnSend(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", plan)
			src.migrate(t)
			cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
			if err != nil {
				t.Fatal(err)
			}
			urdrtest.Run(t, src.app)
			if err := action.Await(ctx, cmd.Token); err != nil {
				t.Fatal(err, action.Err())
			}
			if ignored.Load() != 1 || calls.calls.Load() != 2 || len(ids) != 1 {
				t.Fatalf("%d lost, %d calls, decisions of %q", ignored.Load(), calls.calls.Load(), ids)
			}
			if erased != (calls.lookups.Load() > 0) {
				t.Fatalf("%d lookups", calls.lookups.Load())
			}
			if !erased && accountBalance(t, dst.cell, "target") != 7 {
				t.Fatal("the destination ran the command twice")
			}
		})
	}
}

// brokenReplies commits the next command after pass was set and drops every
// other request. No caller learns the outcome.
type brokenReplies struct {
	urdrv1connect.CommandServiceClient
	pass atomic.Bool
}

func (c *brokenReplies) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if c.pass.Swap(false) {
		if _, err := c.CommandServiceClient.ExecuteCommand(ctx, r); err != nil {
			return nil, err
		}
	}
	return nil, connect.NewError(connect.CodeInternal, "no reply")
}

func TestAnOperatorReconcilesFixedSends(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &brokenReplies{CommandServiceClient: depositEndpoint(t, dst)}
	calls.pass.Store(true)
	bank := fixedDeposit(t, calls)
	action := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(time.Hour))
	urdr.OnSend(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(bank))
	src.migrate(t)
	if _, err := src.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
		t.Fatal(err)
	}
	stop := run(t, src.app)
	parked := func(n int) {
		t.Helper()
		eventually(t, "a parked stream", func() bool {
			list, err := src.cell.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: "payments"}.Build())
			return err == nil && len(list.GetStreams()) == n
		})
	}
	parked(1)
	// This one never reaches the destination.
	if _, err := src.deposit.Execute(ctx, depositReq("other", 8)); err != nil {
		t.Fatal(err)
	}
	parked(2)
	stop()
	if _, err := action.ReconcileFixedSends(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("reconciled a running Action: %v", err)
	}
	if err := action.Pause(ctx); err != nil {
		t.Fatal(err)
	}
	erase := func(id string) error {
		_, err := src.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "account", StreamId: id, IgnoredSubscribers: []string{"payments"}}.Build())
		return err
	}
	wantCode(t, erase("source"), connect.CodeFailedPrecondition)
	for range 2 { // The second run finds the settlement.
		open, err := action.ReconcileFixedSends(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(open) != 1 || open[0].ID != "other" || open[0].Version != 1 || open[0].ProcessingID != "pay" || open[0].Err == nil {
			t.Fatalf("unresolved %+v", open)
		}
	}
	if err := erase("source"); err != nil {
		t.Fatal(err)
	}
	wantCode(t, erase("other"), connect.CodeFailedPrecondition)
	if n := accountBalance(t, dst.cell, "target"); n != 7 {
		t.Fatalf("a lookup sent a command: balance %d", n)
	}
}

// A handler goes to another Action while the rest of its work fails. Its send
// was accepted, and the new owner must neither repeat nor lose it.
func TestASplitKeepsFixedSends(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		dst := newFixture(t)
		dst.migrate(t)
		calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
		bank := fixedDeposit(t, calls)
		calls.calls.Store(1) // Loses no reply.
		old, next := open(nil), open(nil)
		failing := credit(bank)
		failing.Then = func(context.Context, urdr.ActionContext, *urdr.FixedSends, *testv1.Deposited) error {
			return errors.New("the rest failed")
		}
		whole := urdr.NewAction(old.app, "accounts")
		urdr.OnSend(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "pay", failing)
		urdr.On(whole, old.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](old, "ledger"))
		old.migrate(t)
		stop := run(t, old.app)
		deposit(t, old.fixture, "source", 7)
		eventually(t, "the event is parked with its decision", func() bool { return whole.Err() != nil && len(sendState(t, old.cell)) == 2 })

		pay, ledger := urdr.NewAction(next.app, "payments"), urdr.NewAction(next.app, "accounts")
		urdr.OnSend(pay, next.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(bank))
		urdr.On(ledger, next.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](next, "ledger"))
		run(t, next.app)
		changeEmission(t, next.app, "split", urdr.WithSplit(ledger, pay))
		stop()
		if err := pay.Pause(ctx); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		eventually(t, "the new owner can reconcile", func() bool {
			open, err := pay.ReconcileFixedSends(ctx)
			return err == nil && len(open) == 0
		})
		if err := pay.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		if n := accountBalance(t, dst.cell, "target"); n != 7 || calls.calls.Load() != 2 {
			t.Fatalf("balance %d after %d calls", n, calls.calls.Load()-1)
		}
	})
}

func TestAFixedSendNeedsAFixedContract(t *testing.T) {
	t.Parallel()
	src, dst := newFixture(t), newFixture(t)
	defer func() {
		if p, _ := recover().(string); !strings.Contains(p, "WithRemoteContract") {
			t.Fatalf("panic %q", p)
		}
	}()
	urdr.OnSend(urdr.NewAction(src.app, "payments"), src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(trackedDeposit(depositEndpoint(t, dst))))
}
