package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
)

type depositRemote = urdr.RemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]

// fixedDeposit is trackedDeposit for the contract that the destination has now.
func fixedDeposit(t *testing.T, app *urdr.App, commands urdrv1connect.CommandServiceClient) *depositRemote {
	t.Helper()
	return fixedDepositTo(t, app, "bank", commands)
}

func fixedDepositTo(t *testing.T, app *urdr.App, name string, commands urdrv1connect.CommandServiceClient) *depositRemote {
	t.Helper()
	client := urdr.NewCommandClient[*testv1.DepositRequest, *testv1.DepositResponse](urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
	contract, err := client.Contract(t.Context(), depositReq("target", 1))
	if err != nil {
		t.Fatal(err)
	}
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](app, name, urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId, urdr.WithRemoteContract(contract))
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
	bank := fixedDeposit(t, src.app, calls)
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
	bank := fixedDeposit(t, src.app, calls)
	var attempts atomic.Int32
	plan := credit(bank)
	plan.Then = func(ctx context.Context, a urdr.ActionContext, s *urdr.FixedSends, e *testv1.Deposited) error {
		if d := s.Decision("credit"); d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != a.Effect("credit") {
			t.Errorf("decision %v", d)
		}
		if _, err := bank.SendFixed(s, "late", depositReq("target", 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("a send after the plan: %v", err)
		}
		if _, err := bank.Send(ctx, a, "credit", depositReq("target", 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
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
			bank := fixedDeposit(t, src.app, calls)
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
	bank := fixedDeposit(t, src.app, calls)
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
	if _, err := ops.ReconcileFixedSends(ctx, action); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("reconciled a running Action: %v", err)
	}
	if err := ops.Pause(ctx, action); err != nil {
		t.Fatal(err)
	}
	erase := func(id string) error {
		_, err := src.cell.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "account", StreamId: id, IgnoredSubscribers: []string{"payments"}}.Build())
		return err
	}
	wantCode(t, erase("source"), connect.CodeFailedPrecondition)
	for range 2 { // The second run finds the settlement.
		open, err := ops.ReconcileFixedSends(ctx, action)
		if err != nil {
			t.Fatal(err)
		}
		if len(open) != 1 || open[0].ID != "other" || open[0].Version != 1 || open[0].ProcessingID != "pay" || open[0].Err == nil {
			t.Fatalf("unresolved %+v", open)
		}
	}
	srv := httptest.NewServer(src.app.AdminHandler())
	defer srv.Close()
	page, err := adminClientAt(srv.URL).ListRequests(ctx, v.ListRequestsRequest_builder{Name: "payments"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var reconciled int
	for _, entry := range page.GetRequests() {
		if entry.GetKind() == v.RequestKind_REQUEST_KIND_RECONCILE_FIXED_SENDS {
			reconciled++
		}
	}
	if reconciled != 1 {
		t.Fatalf("found %d reconciliations by subscriber, want one: %v", reconciled, page)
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
		calls.calls.Store(1) // Loses no reply.
		old, next := open(nil), open(nil)
		failing := credit(fixedDeposit(t, old.app, calls))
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
		urdr.OnSend(pay, next.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(fixedDeposit(t, next.app, calls)))
		urdr.On(ledger, next.accounts, (*testv1.AccountEvent).GetDeposited, "ledger", noting[*testv1.Deposited](next, "ledger"))
		run(t, next.app)
		changeEmission(t, next.app, "split", ops.WithSplit(ledger, pay))
		stop()
		if err := ops.Pause(ctx, pay); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		eventually(t, "the new owner can reconcile", func() bool {
			open, err := ops.ReconcileFixedSends(ctx, pay)
			return err == nil && len(open) == 0
		})
		if err := ops.Resume(ctx, pay); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, next.app)
		if n := accountBalance(t, dst.cell, "target"); n != 7 || calls.calls.Load() != 2 {
			t.Fatalf("balance %d after %d calls", n, calls.calls.Load()-1)
		}
	})
}

// delayedRequests keeps the last request instead of delivering it.
type delayedRequests struct {
	urdrv1connect.CommandServiceClient
	calls atomic.Int32
	last  atomic.Pointer[v.ExecuteCommandRequest]
}

func (c *delayedRequests) ExecuteCommand(_ context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	c.calls.Add(1)
	c.last.Store(r)
	return nil, connect.NewError(connect.CodeUnavailable, "still on its way")
}

// A backup from before the first delivery knows nothing of what an Action sent
// later. One send was accepted, together with a recorded choice and a tracked
// send that depend on it. The other one is still on its way.
func TestRestoreFixedSends(t *testing.T) {
	ctx := awaitCtx(t)
	cell, dst := urdrtest.NewCluster(), newFixture(t)
	dst.migrate(t)
	commands := depositEndpoint(t, dst)
	fixed, tracked, delayed := &loseEffectReply{CommandServiceClient: commands}, &loseEffectReply{CommandServiceClient: commands}, &delayedRequests{CommandServiceClient: commands}
	fixed.calls.Store(1) // Neither loses a reply.
	tracked.calls.Store(1)
	ledger := recovery.WorkDirectory(t.TempDir())
	var choices atomic.Int32
	owner := func(c urdr.Cell) (*fixture, *urdr.Action) {
		src := newFixtureFor(nil, func() urdr.Cell { return c })
		bank, late, receipts := fixedDeposit(t, src.app, fixed), fixedDepositTo(t, src.app, "late", delayed), remoteTo(src.app, "receipts", tracked)
		a := urdr.NewAction(src.app, "payments", urdr.WithMaxBackoff(10*time.Millisecond))
		if err := ops.RecordWork(ctx, a, ledger); err != nil {
			t.Fatal(err)
		}
		urdr.OnSend(a, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", urdr.SendPlan[*testv1.Deposited]{
			To: []urdr.FixedDestination{bank, late},
			Send: func(s *urdr.FixedSends, e *testv1.Deposited) error {
				to := bank
				if s.ID == "other" {
					to = late
				}
				_, err := to.SendFixed(s, "credit", depositReq("target", e.GetAmount()))
				return err
			},
			Then: func(ctx context.Context, a urdr.ActionContext, _ *urdr.FixedSends, e *testv1.Deposited) error {
				if a.ID == "other" {
					return nil
				}
				receipt, err := urdr.StepResult(ctx, a, "choose", func(context.Context) (*testv1.DepositRequest, error) {
					return depositReq("receipt", int64(choices.Add(1))), nil
				})
				if err == nil {
					_, err = receipts.Send(ctx, a, "receipt", receipt)
				}
				return err
			},
		})
		src.migrate(t)
		return src, a
	}
	before, _ := owner(cell)
	deposit(t, before, "source", 7)
	deposit(t, before, "other", 8)
	backup := cell.Backup()
	stop := run(t, before.app)
	eventually(t, "both sends", func() bool { return tracked.calls.Load() == 2 && delayed.last.Load() != nil })
	stop()

	storage := backup()
	s := storage.Recovery(recovery.EpochDirectory(t.TempDir()))
	defer func() { _ = s.Close() }()
	epoch := recovery.NewEpoch()
	if err := errors.Join(s.Isolate(ctx, epoch), recovery.RestoreWork(ctx, s, epoch, "payments", ledger)); err != nil {
		t.Fatal(err)
	}
	report, err := s.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	approval := recovery.Approval{Epoch: epoch, Operator: "test", Digest: report.Digest(), Evidence: map[recovery.Question]string{}}
	for _, q := range report.Questions {
		approval.Evidence[q] = "checked"
	}
	if err := s.Resume(ctx, approval); err != nil {
		t.Fatal(err)
	}
	current, err := storage.Reopen()
	if err != nil {
		t.Fatal(err)
	}
	after, a := owner(current)
	executed := delayed.calls.Load()
	open, err := ops.ReconcileFixedSends(ctx, a)
	if err != nil || len(open) != 1 || open[0].ID != "other" {
		t.Fatalf("unresolved %+v, %v", open, err)
	}
	for j := range current.Shards() {
		out, err := current.ScanState(ctx, v.ScanStateRequest_builder{Shard: int32(j), Prefix: "effect/", Limit: 100}.Build())
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range out.GetEntries() {
			record := new(v.EffectRecord)
			if proto.Unmarshal(e.GetValue(), record) == nil && record.GetSend().GetName() == "credit" && record.GetAttempt() != 0 {
				t.Fatalf("an attempt that never was: %v", record)
			}
		}
	}
	if err := ops.Resume(ctx, a); err != nil {
		t.Fatal(err)
	}
	stop = run(t, after.app)
	defer stop()
	parked := func() []*v.DeliveryFailure {
		list, err := current.ListParked(ctx, v.ListParkedRequest_builder{Subscriber: "payments"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return list.GetStreams()
	}
	eventually(t, "the unresolved event waits", func() bool { return len(parked()) == 1 && parked()[0].GetStreamId() == "other" })
	_, err = current.SkipFailure(ctx, v.SkipFailureRequest_builder{Subscriber: "payments", Position: parked()[0].GetPosition(), Actor: "operator"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	_, err = current.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "account", StreamId: "other", IgnoredSubscribers: []string{"payments"}}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)
	if n := delayed.calls.Load(); n != executed {
		t.Fatalf("sent %d commands whose outcome is unknown", n-executed)
	}

	// The request arrives, and the next attempt finds its decision.
	if _, err := commands.ExecuteCommand(ctx, delayed.last.Load()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, after.app)
	if fixed.calls.Load() != 2 || tracked.calls.Load() != 2 || delayed.calls.Load() != executed || choices.Load() != 1 {
		t.Fatalf("sent %d, %d and %d again, %d choices", fixed.calls.Load()-2, tracked.calls.Load()-2, delayed.calls.Load()-executed, choices.Load())
	}
	if target, receipt := accountBalance(t, dst.cell, "target"), accountBalance(t, dst.cell, "receipt"); target != 15 || receipt != 1 {
		t.Fatalf("balances %d and %d", target, receipt)
	}

	// An event of the new epoch goes out as usual.
	deposit(t, after, "source", 3)
	eventually(t, "a new send", func() bool { return fixed.calls.Load() == 3 })
}

func TestAFixedSendNeedsAFixedContract(t *testing.T) {
	t.Parallel()
	src, dst := newFixture(t), newFixture(t)
	defer func() {
		if p, _ := recover().(string); !strings.Contains(p, "WithRemoteContract") {
			t.Fatalf("panic %q", p)
		}
	}()
	urdr.OnSend(urdr.NewAction(src.app, "payments"), src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(trackedDeposit(src.app, depositEndpoint(t, dst))))
}

// The first send loses its reply. The destination stays down for one lookup.
type probeBank struct {
	urdrv1connect.CommandServiceClient
	accepted      bool
	sends, probes atomic.Int32
	early         atomic.Bool
}

func (b *probeBank) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if b.sends.Add(1) == 1 {
		if b.accepted {
			if _, err := b.CommandServiceClient.ExecuteCommand(ctx, r); err != nil {
				return nil, err
			}
		}
		return nil, connect.NewError(connect.CodeUnavailable, "lost connection")
	}
	if b.probes.Load() < 2 {
		b.early.Store(true)
	}
	return b.CommandServiceClient.ExecuteCommand(ctx, r)
}

func (b *probeBank) LookupCommand(ctx context.Context, r *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	if b.probes.Add(1) == 1 {
		return nil, connect.NewError(connect.CodeUnavailable, "still down")
	}
	return b.CommandServiceClient.LookupCommand(ctx, r)
}

func TestAFixedSendProbesWithALookup(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		t.Run(map[bool]string{true: "accepted", false: "missing"}[accepted], func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			src, dst := newFixture(t), newFixture(t)
			dst.migrate(t)
			bank := &probeBank{CommandServiceClient: depositEndpoint(t, dst), accepted: accepted}
			action := urdr.NewAction(src.app, "payments", urdr.WithDestination(urdr.NewDestination(2, 100)))
			urdr.OnSend(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", credit(fixedDeposit(t, src.app, bank)))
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
			if bank.early.Load() || bank.sends.Load() != want || bank.probes.Load() != 2 {
				t.Fatalf("%d sends, %d probes, sent before a successful lookup: %v", bank.sends.Load(), bank.probes.Load(), bank.early.Load())
			}
			if balance := accountBalance(t, dst.cell, "target"); balance != 7 {
				t.Fatalf("balance %d", balance)
			}
		})
	}
}
