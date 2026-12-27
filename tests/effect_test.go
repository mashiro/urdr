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
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/urdrtest"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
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

// unreached loses the first command before it gets to the destination.
type unreached struct {
	*loseEffectReply
	lost atomic.Bool
}

func (c *unreached) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if !c.lost.Swap(true) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost on the way")
	}
	return c.loseEffectReply.ExecuteCommand(ctx, r)
}

// payingAction sends one tracked deposit for each deposit on the source. It
// reports what each send returned. After an error it keeps its grant until
// leave is closed.
func payingAction(t *testing.T, src *fixture, commands urdrv1connect.CommandServiceClient, answers chan<- error, leave <-chan struct{}) *urdr.Action {
	t.Helper()
	action := urdr.NewAction(src.app, "payments")
	payOnDeposit(src, action, commands, answers, leave)
	src.migrate(t)
	return action
}

func payOnDeposit(src *fixture, action *urdr.Action, commands urdrv1connect.CommandServiceClient, answers chan<- error, leave <-chan struct{}) {
	bank := trackedDeposit(src.app, commands)
	urdr.On(action, src.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, e *testv1.Deposited) error {
		d, err := bank.Send(ctx, a, "credit", depositReq("target", e.GetAmount()))
		if err == nil && d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
			err = errors.New("not accepted")
		}
		answers <- err
		if err != nil {
			select {
			case <-leave:
			case <-ctx.Done():
			}
		}
		return err
	})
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

func TestAnOperatorReconcilesASendOfAPausedAction(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
	answers, leave := make(chan error, 1), make(chan struct{})
	action := payingAction(t, src, calls, answers, leave)
	receipts := urdr.NewAction(newFixtureFor(src.db, src.another).app, "receipts")
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	run(t, src.app)
	if err := answer(ctx, answers); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("the first send: %v", err)
	}
	bank, send := trackedDeposit(newFixtureFor(src.db, src.another).app, calls), onlyPendingSend(t, src.app)
	operator := urdr.WithActor(ctx, "ops")
	if _, err := ops.ReconcileSend(operator, bank, action, send); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a send of a running Action: %v", err)
	}
	if err := ops.Pause(operator, action); err != nil {
		t.Fatal(err)
	}
	other := urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](newFixtureFor(src.db, src.another).app, "other", urdrtestv1connect.AccountServiceDepositProcedure, calls, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
	before := calls.lookups.Load()
	for what, refused := range map[string]func() (*v.Decision, error){
		"another destination": func() (*v.Decision, error) { return ops.ReconcileSend(operator, other, action, send) },
		"another Action":      func() (*v.Decision, error) { return ops.ReconcileSend(operator, bank, receipts, send) },
	} {
		if d, err := refused(); d != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("%s: %v, %v", what, d, err)
		}
	}
	if got := calls.lookups.Load(); got != before {
		t.Errorf("%d lookups for sends of somebody else", got-before)
	}
	if _, err := ops.ReconcileSend(operator, bank, action, send); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a send whose handler still runs: %v", err)
	}
	close(leave)
	var d *v.Decision
	eventually(t, "the send is reconciled", func() bool {
		d, err = ops.ReconcileSend(operator, bank, action, send)
		return err == nil
	})
	if d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED || d.GetCommandId() != send.GetKey() {
		t.Fatalf("reconciled %v", d)
	}
	before = calls.lookups.Load()
	if again, err := ops.ReconcileSend(operator, bank, action, send); err != nil || !proto.Equal(again, d) || calls.lookups.Load() != before {
		t.Errorf("a retry: %v, %v", again, err)
	}
	requests, err := operatorClient(t, src.app).ListRequests(ctx, v.ListRequestsRequest_builder{Name: "payments"}.Build())
	if err != nil || len(requests.GetRequests()) != 2 {
		t.Fatalf("requests: %v, %v", requests, err)
	}
	if r := requests.GetRequests()[0]; r.GetKind() != v.RequestKind_REQUEST_KIND_RECONCILE_SEND || r.GetActor() != "ops" || r.GetPosition() != send.GetPosition() || r.GetEvidence() != send.GetKey()+" accepted" {
		t.Errorf("logged %v", r)
	}

	if err := ops.Resume(operator, action); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(answer(ctx, answers), action.Await(ctx, cmd.Token)); err != nil {
		t.Fatal(err, action.Err())
	}
	if calls.calls.Load() != 1 || accountBalance(t, dst.cell, "target") != 7 {
		t.Errorf("%d executions", calls.calls.Load())
	}
}

// archivedBank simulates losing the reply and then the live decision. Only
// the archive retains the outcome of the original attempt.
type archivedBank struct {
	urdrv1connect.CommandServiceClient
	decision *v.Decision
	sends    int
}

func (b *archivedBank) PrepareCommand(ctx context.Context, r *v.PrepareCommandRequest) (*v.PrepareCommandResponse, error) {
	answer, err := b.CommandServiceClient.PrepareCommand(ctx, r)
	if err == nil {
		answer.GetContract().SetDecideBefore(timestamppb.New(time.Now().Add(-time.Hour)))
	}
	return answer, err
}

func (b *archivedBank) ExecuteCommand(_ context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	req := new(testv1.DepositRequest)
	if err := proto.Unmarshal(r.GetRequest(), req); err != nil {
		return nil, err
	}
	b.sends++
	s := req.GetResend()
	b.decision = v.Decision_builder{Source: s.GetSource(), Epoch: s.GetEpoch(), CommandId: s.GetCommandId(),
		Operation: s.GetOperation(), InputDigest: s.GetInputDigest(), Outcome: v.Decision_OUTCOME_ACCEPTED,
		StreamType: "account", StreamId: req.GetAccountId(), Versions: []uint64{1}}.Build()
	return nil, connect.NewError(connect.CodeUnavailable, "lost reply")
}

func (*archivedBank) LookupCommand(context.Context, *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	return nil, refusal(urdr.ReasonResendExpired)
}

func TestReconcileArchivedDecision(t *testing.T) {
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	bank := &archivedBank{CommandServiceClient: depositEndpoint(t, dst)}
	answers := make(chan error, 1)
	leave := make(chan struct{})
	ledger := recovery.WorkDirectory(t.TempDir())
	a := urdr.NewAction(src.app, "payments")
	if err := ops.RecordWork(ctx, a, ledger); err != nil {
		t.Fatal(err)
	}
	payOnDeposit(src, a, bank, answers, leave)
	src.migrate(t)
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	run(t, src.app)
	wantCode(t, answer(ctx, answers), connect.CodeUnavailable)
	operator := urdr.WithActor(ctx, "ops")
	if err := ops.Pause(operator, a); err != nil {
		t.Fatal(err)
	}
	send := onlyPendingSend(t, src.app)
	var proof *v.Decision
	queries := 0
	lookup := func(_ context.Context, r *v.Resend) (*v.Decision, error) {
		queries++
		if r.GetCommandId() != send.GetKey() {
			t.Fatal("asked about another command")
		}
		return proof, nil
	}
	c := urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](newFixtureFor(src.db, src.another).app, "bank", urdrtestv1connect.AccountServiceDepositProcedure, bank, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId, urdr.WithDecisionArchive(lookup))
	standby := urdr.NewAction(newFixtureFor(src.db, src.another).app, "payments")
	if _, err := ops.ReconcileSend(operator, c, standby, send); connect.CodeOf(err) != connect.CodeFailedPrecondition || queries != 0 {
		t.Fatal("standby lookup", err, queries)
	}
	if _, err := ops.ReconcileSend(ctx, c, a, send); err == nil || queries != 0 {
		t.Fatal("anonymous lookup", err, queries)
	}
	if _, err := ops.ReconcileSend(operator, c, a, send); err == nil {
		t.Fatal("absence of evidence resolved the send")
	}
	proof = proto.CloneOf(bank.decision)
	proof.SetInputDigest([]byte("another command"))
	if _, err := ops.ReconcileSend(operator, c, a, send); err == nil {
		t.Fatal("used a decision on a different input")
	}
	// A recovery lookup must never seal a decision the Cell cannot import.
	var row recovery.ActionWork
	if err := ledger.VisitWork(ctx, func(w recovery.ActionWork) error { row = w; return nil }); err != nil {
		t.Fatal(err)
	}
	proof = proto.CloneOf(bank.decision)
	proof.SetStreamId(strings.Repeat("a", 1<<20))
	if _, err := ops.ConfirmWork(operator, c, ledger, row.Source, row.Key); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("oversized evidence: %v", err)
	}
	proof = bank.decision
	if got, err := ops.ConfirmWork(operator, c, ledger, row.Source, row.Key); err != nil || !proto.Equal(got, proof) {
		t.Fatal("confirming the archived decision", err)
	}
	close(leave)
	var d *v.Decision
	eventually(t, "the worker releases its grant", func() bool {
		d, err = ops.ReconcileSend(operator, c, a, send)
		return err == nil
	})
	if !proto.Equal(d, proof) || queries < 3 {
		t.Fatalf("archived decision: %v, queries: %d", d, queries)
	}
	before := queries
	if err := ops.Resume(operator, a); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(answer(ctx, answers), a.Await(ctx, cmd.Token)); err != nil || bank.sends != 1 || queries != before {
		t.Fatal(err, bank.sends, queries)
	}
}

func TestReconcilingAnUndecidedSendLeavesItOpen(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	src, dst := newFixture(t), newFixture(t)
	dst.migrate(t)
	calls := &unreached{loseEffectReply: &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}}
	calls.calls.Store(1) // Only the first reply gets lost, and this one is not the first.
	answers, leave := make(chan error, 1), make(chan struct{})
	action := payingAction(t, src, calls, answers, leave)
	cmd, err := src.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	run(t, src.app)
	if err := answer(ctx, answers); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("the first send: %v", err)
	}
	if err := ops.Pause(ctx, action); err != nil {
		t.Fatal(err)
	}
	close(leave)
	send := onlyPendingSend(t, src.app)
	if d, err := ops.ReconcileSend(ctx, trackedDeposit(newFixtureFor(src.db, src.another).app, calls), action, send); d != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition || calls.lookups.Load() != 1 {
		t.Fatalf("an undecided send: %v, %v after %d lookups", d, err, calls.lookups.Load())
	}
	if again := onlyPendingSend(t, src.app); again.GetAttempt() != 1 || calls.calls.Load() != 1 {
		t.Fatalf("after the refusal: %v, %d executions", again, calls.calls.Load()-1)
	}
	if err := ops.Resume(ctx, action); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(answer(ctx, answers), action.Await(ctx, cmd.Token)); err != nil {
		t.Fatal(err, action.Err())
	}
	if calls.calls.Load() != 2 || accountBalance(t, dst.cell, "target") != 7 {
		t.Errorf("%d executions", calls.calls.Load()-1)
	}
}

func TestAnOperatorReconcilesASendFromBeforeARestore(t *testing.T) {
	t.Parallel()
	onRestore(t, func(t *testing.T, r *restore) {
		ctx := awaitCtx(t)
		dst := newFixture(t)
		dst.migrate(t)
		calls := &loseEffectReply{CommandServiceClient: depositEndpoint(t, dst)}
		answers := make(chan error, 1)
		payingAction(t, r.fixture, calls, answers, nil)
		if _, err := r.deposit.Execute(ctx, depositReq("source", 7)); err != nil {
			t.Fatal(err)
		}
		stop := run(t, r.app)
		if err := answer(ctx, answers); connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("the first send: %v", err)
		}
		stop()

		after := r.reopen()
		action := payingAction(t, after, calls, answers, nil)
		send := onlyPendingSend(t, after.app)
		d, err := ops.ReconcileSend(ctx, trackedDeposit(newFixtureFor(after.db, after.another).app, calls), action, send)
		if err != nil || d.GetOutcome() != v.Decision_OUTCOME_ACCEPTED {
			t.Fatalf("reconciled %v, %v", d, err)
		}
		if err := ops.Resume(ctx, action); err != nil {
			t.Fatal(err)
		}
		run(t, after.app)
		if err := answer(ctx, answers); err != nil {
			t.Fatal(err, action.Err())
		}
		urdrtest.Settle(t, after.app)
		if calls.calls.Load() != 1 || accountBalance(t, dst.cell, "target") != 7 {
			t.Errorf("%d executions", calls.calls.Load())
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
