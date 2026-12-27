package urdr_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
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
	"github.com/mashiro/urdr/urdrtest"
)

type depositRemote = urdr.RemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]

// remoteRelease is a release whose Action "payments" can send to two other
// applications for each deposit on the source. bank is nil in a release that
// left it out.
type remoteRelease struct {
	*fixture
	bank, vault *depositRemote
	transfer    *urdr.Command[urdr.Both[Account, Account], *testv1.TransferRequest]
}

type remoteHandler func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error

// remoteSends are the applications of one test, and the connections to them.
type remoteSends struct {
	source      *fixture
	bank, vault *fixture
	// lost is the connection to the bank of the release that stops.
	lost            *loseAll
	direct, toVault urdrv1connect.CommandServiceClient
	event           string
	remoteSetup
}

// remoteSetup is what the Action has in every release.
type remoteSetup struct {
	group []urdr.GroupOption
	on    []urdr.ActionOption
}

func remoteTo(app *urdr.App, name string, commands urdrv1connect.CommandServiceClient) *depositRemote {
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](app, name, urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
}

// loseAll loses the answer to each command, or the command itself. That can
// still arrive later.
type loseAll struct {
	urdrv1connect.CommandServiceClient
	arrives bool
	late    *v.ExecuteCommandRequest
}

func (c *loseAll) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	c.late = r
	if c.arrives {
		_, _ = c.CommandServiceClient.ExecuteCommand(ctx, r)
	}
	return nil, connect.NewError(connect.CodeUnavailable, "lost")
}

// release makes a release that is not started yet. bank is its connection to the
// bank, or nil if it has none.
func (s *remoteSends) release(t *testing.T, handle remoteHandler, bank urdrv1connect.CommandServiceClient) (*remoteRelease, *urdr.Action) {
	t.Helper()
	return s.releaseOn(t, newFixtureFor(s.source.db, s.source.another), handle, bank)
}

func (s *remoteSends) releaseOn(t *testing.T, f *fixture, handle remoteHandler, bank urdrv1connect.CommandServiceClient) (*remoteRelease, *urdr.Action) {
	t.Helper()
	r := &remoteRelease{fixture: f, vault: remoteTo(f.app, "vault", s.toVault), transfer: newTransfer(f)}
	if bank != nil {
		r.bank = remoteTo(f.app, "bank", bank)
	}
	action := urdr.NewAction(r.app, "payments", s.group...)
	urdr.On(action, r.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error { return handle(ctx, r, a) }, s.on...)
	return r, action
}

func toBank(target string, amount int64) remoteHandler {
	return func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		_, err := r.bank.Send(ctx, a, "credit", depositReq(target, amount))
		return err
	}
}

func toVault(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
	_, err := r.vault.Send(ctx, a, "credit", depositReq("target", 7))
	return err
}

// toThree sends to three accounts of the bank.
func toThree(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
	var problem error
	for _, account := range []string{"a", "b", "c"} {
		_, err := r.bank.SendItem(ctx, a, "credit", account, depositReq(account, 7))
		problem = cmp.Or(problem, err)
	}
	return problem
}

func toNobody(context.Context, *remoteRelease, urdr.ActionContext) error { return nil }

// beginRemoteSend has a former release send and stop without the answer. The request
// was decided, or it did not arrive.
func beginRemoteSend(t *testing.T, ctx context.Context, arrived bool, send remoteHandler, setup ...remoteSetup) *remoteSends {
	t.Helper()
	s := &remoteSends{source: newFixture(t), bank: newFixture(t), vault: newFixture(t)}
	if len(setup) > 0 {
		s.remoteSetup = setup[0]
	}
	s.bank.migrate(t)
	s.vault.migrate(t)
	s.direct, s.toVault = depositEndpoint(t, s.bank), depositEndpoint(t, s.vault)
	s.lost = &loseAll{CommandServiceClient: s.direct, arrives: arrived}
	failed := make(chan error, 1)
	former, _ := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		err := send(ctx, r, a)
		select {
		case failed <- err:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}, s.lost)
	former.migrate(t)
	cmd, err := former.deposit.Execute(ctx, depositReq("source", 7))
	if err != nil {
		t.Fatal(err)
	}
	s.event = cmd.Token
	stop := run(t, former.app)
	err = answer(ctx, failed)
	stop()
	if connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("the send of the former release: %v, want a lost answer", err)
	}
	return s
}

// TestAReleaseThatChangesARemoteSendFinishesIt stops a release after its send
// and before the event is done. Whatever the next release does for the event,
// the request that was begun is decided once and nothing else is sent for it.
func TestAReleaseThatChangesARemoteSendFinishesIt(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		former remoteHandler
		next   remoteHandler
		// target is the balance in the bank in the end, and other the one in the vault.
		target int64
	}{
		"the same request":    {toBank("target", 7), toBank("target", 7), 7},
		"another amount":      {toBank("target", 7), toBank("target", 70), 7},
		"another target":      {toBank("target", 7), toBank("elsewhere", 7), 7},
		"another destination": {toBank("target", 7), toVault, 7},
		"no send":             {toBank("target", 7), toNobody, 7},
		"no send, rejected":   {toBank("target", -1), toNobody, 0},
		"one item less": {
			func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
				_, err := r.bank.SendItem(ctx, a, "credit", "a", depositReq("target", 7))
				return err
			},
			func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
				_, err := r.bank.SendItem(ctx, a, "credit", "b", depositReq("target", 1))
				return err
			}, 8,
		},
	} {
		for how, arrived := range map[string]bool{"decided": true, "lost on the way": false} {
			t.Run(name+"/"+how, func(t *testing.T) {
				t.Parallel()
				ctx := awaitCtx(t)
				s := beginRemoteSend(t, ctx, arrived, c.former)
				next, action := s.release(t, c.next, s.direct)
				urdrtest.Run(t, next.app)
				if err := action.Await(ctx, s.event); err != nil {
					t.Fatal(err, action.Err())
				}
				// The first request can still be on its way, from a process that lost its grant.
				_, _ = s.direct.ExecuteCommand(ctx, s.lost.late)
				if got := accountBalance(t, s.bank.cell, "target"); got != c.target {
					t.Errorf("the bank has %d, want %d", got, c.target)
				}
				for where, got := range map[string]int64{"the other account": accountBalance(t, s.bank.cell, "elsewhere"), "the vault": accountBalance(t, s.vault.cell, "target")} {
					if got != 0 {
						t.Errorf("%s has %d, want nothing", where, got)
					}
				}
				open, err := operatorClient(t, next.app).ListPendingSends(ctx, &v.ListPendingSendsRequest{})
				if err != nil || len(open.GetSends()) != 0 {
					t.Errorf("pending sends: %v, %v", open, err)
				}
			})
		}
	}
}

// TestASendToAnUnknownDestinationWaits has a release that cannot reach the
// destination of a former one. It keeps the event until another release can.
func TestASendToAnUnknownDestinationWaits(t *testing.T) {
	t.Parallel()
	for name, next := range map[string]remoteHandler{"another destination": toVault, "no send": toNobody} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			s := beginRemoteSend(t, ctx, false, toBank("target", 7))
			unaware, action := s.release(t, next, nil)
			stop := run(t, unaware.app)
			eventually(t, "the event waits with the reason", func() bool {
				err := action.Err()
				return err != nil && strings.Contains(err.Error(), "keep its RemoteCommand") && strings.Contains(err.Error(), `"bank"`)
			})
			if send := onlyPendingSend(t, unaware.app); send.GetDestination() != "bank" || send.GetProcedure() != urdrtestv1connect.AccountServiceDepositProcedure {
				t.Errorf("the pending send = %v", send)
			}
			stop()
			aware, action := s.release(t, next, s.direct)
			urdrtest.Run(t, aware.app)
			if err := action.Await(ctx, s.event); err != nil {
				t.Fatal(err, action.Err())
			}
			if bank, vault := accountBalance(t, s.bank.cell, "target"), accountBalance(t, s.vault.cell, "target"); bank != 7 || vault != 0 {
				t.Errorf("the bank has %d and the vault %d, want 7 and 0", bank, vault)
			}
		})
	}
}

// TestAFormerSendWaitsForItsHandler finishes a send only after the handler, which
// may fail first.
func TestAFormerSendWaitsForItsHandler(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	s := beginRemoteSend(t, ctx, false, toBank("target", 7))
	runs := 0
	next, action := s.release(t, func(context.Context, *remoteRelease, urdr.ActionContext) error {
		if got := accountBalance(t, s.bank.cell, "target"); got != 0 {
			t.Errorf("the bank has %d before the handler is done", got)
		}
		if runs++; runs < 3 {
			return errors.New("not yet")
		}
		return nil
	}, s.direct)
	urdrtest.Run(t, next.app)
	if err := action.Await(ctx, s.event); err != nil {
		t.Fatal(err, action.Err())
	}
	if got := accountBalance(t, s.bank.cell, "target"); runs != 3 || got != 7 {
		t.Errorf("%d runs and %d in the bank, want 3 and 7", runs, got)
	}
}

// TestGoingBackRepeatsNoFormerSend has the next release finish a send and stop
// before the event is done. The former release comes back and gets the decision.
func TestGoingBackRepeatsNoFormerSend(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	s := beginRemoteSend(t, ctx, false, toBank("target", 7))
	sent := make(chan error, 1)
	next, _ := s.release(t, func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		sent <- toVault(ctx, r, a)
		<-ctx.Done()
		return ctx.Err()
	}, s.direct)
	stop := run(t, next.app)
	err := answer(ctx, sent)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	calls := &loseEffectReply{CommandServiceClient: s.direct}
	calls.calls.Store(1)
	back, action := s.release(t, toBank("target", 7), calls)
	urdrtest.Run(t, back.app)
	if err := action.Await(ctx, s.event); err != nil {
		t.Fatal(err, action.Err())
	}
	if calls.calls.Load() != 1 || calls.lookups.Load() != 0 {
		t.Errorf("the former release asked the bank again: %d executions, %d lookups", calls.calls.Load()-1, calls.lookups.Load())
	}
	if bank, vault := accountBalance(t, s.bank.cell, "target"), accountBalance(t, s.vault.cell, "target"); bank != 7 || vault != 0 {
		t.Errorf("the bank has %d and the vault %d, want 7 and 0", bank, vault)
	}
}

// noOutcome is a destination that cannot say any more what it decided.
type noOutcome struct {
	urdrv1connect.CommandServiceClient
	executed atomic.Int32
}

func (c *noOutcome) LookupCommand(context.Context, *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	return nil, refusal(urdr.ReasonResendExpired)
}

func (c *noOutcome) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	c.executed.Add(1)
	return c.CommandServiceClient.ExecuteCommand(ctx, r)
}

// TestAFormerSendWithoutAnOutcomeKeepsTheEvent leaves a send that nobody makes
// any more to an operator, if the destination has forgotten it.
func TestAFormerSendWithoutAnOutcomeKeepsTheEvent(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	s := beginRemoteSend(t, ctx, true, toBank("target", 7))
	forgetful := &noOutcome{CommandServiceClient: s.direct}
	next, action := s.release(t, toNobody, forgetful)
	run(t, next.app)
	eventually(t, "the event waits with the reason", func() bool {
		return urdr.ReasonOf(action.Err()) == urdr.ReasonResendExpired && strings.Contains(action.Err().Error(), `"credit"`)
	})
	onlyPendingSend(t, next.app)
	if n := forgetful.executed.Load(); n != 0 {
		t.Errorf("%d more executions, want none", n)
	}
}

// goneBank is a destination that is not there any more.
type goneBank struct {
	urdrv1connect.CommandServiceClient
}

func (goneBank) LookupCommand(context.Context, *v.LookupCommandRequest) (*v.LookupCommandResponse, error) {
	return nil, connect.NewError(connect.CodeUnavailable, "switched off")
}

// TestAFormerDestinationThatIsGoneStopsNoOtherEvent moves an Action with a
// Destination to the vault while the bank is down. That says nothing about the
// vault, so only the event with the open send waits.
func TestAFormerDestinationThatIsGoneStopsNoOtherEvent(t *testing.T) {
	t.Parallel()
	for name, handle := range map[string]remoteHandler{"another destination": toVault, "no send": toNobody} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			s := beginRemoteSend(t, ctx, false, toBank("target", 7), remoteSetup{group: []urdr.GroupOption{urdr.WithDestination(urdr.NewDestination(4, 1000)), urdr.WithMaxBackoff(10 * time.Millisecond)}})
			next, action := s.release(t, handle, goneBank{s.direct})
			run(t, next.app)
			eventually(t, "only the stream with the send is parked", func() bool {
				parked, _, err := ops.ListParked(ctx, action, "", 10)
				return err == nil && len(parked) == 1
			})
			for i := range 20 {
				cmd, err := next.deposit.Execute(ctx, depositReq(fmt.Sprint("other-", i), 1))
				if err != nil {
					t.Fatal(err)
				}
				if err := action.Await(ctx, cmd.Token); err != nil {
					t.Fatalf("event %d: %v", i, err)
				}
			}
			onlyPendingSend(t, next.app)
		})
	}
}

// leavingCell is a Cell whose process can lose its grant, and that still tries
// to record what it got.
type leavingCell struct {
	urdr.Cell
	grant    atomic.Pointer[string]
	recorded chan error
}

func (c *leavingCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	out, err := c.Cell.PullDelivery(ctx, r)
	if err == nil && len(out.GetGrant().GetRecords()) > 0 {
		c.grant.Store(new(out.GetGrant().GetGrantId()))
	}
	return out, err
}

func (c *leavingCell) RecordEffect(ctx context.Context, r *v.RecordEffectRequest) (*v.RecordEffectResponse, error) {
	if !r.HasDecision() {
		return c.Cell.RecordEffect(ctx, r)
	}
	out, err := c.Cell.RecordEffect(context.WithoutCancel(ctx), r)
	c.recorded <- err
	return out, err
}

// slowBank holds back the answer to the first request it gets, or that request.
type slowBank struct {
	urdrv1connect.CommandServiceClient
	decideFirst   bool
	asked, answer chan struct{}
}

func (b *slowBank) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	ctx = context.WithoutCancel(ctx)
	if b.decideFirst {
		_, _ = b.CommandServiceClient.ExecuteCommand(ctx, r)
	}
	close(b.asked)
	<-b.answer
	return b.CommandServiceClient.ExecuteCommand(ctx, r)
}

// TestAProcessThatLosesItsGrantRecordsNoFormerSend takes the grant away from a
// process while it finishes the send of an earlier release. Another process gets
// the event and finishes the send. The first one goes on then, and must not
// record anything.
func TestAProcessThatLosesItsGrantRecordsNoFormerSend(t *testing.T) {
	t.Parallel()
	for name, handle := range map[string]remoteHandler{"another destination": toVault, "no send": toNobody} {
		for when, decideFirst := range map[string]bool{"before the decision": false, "after the decision": true} {
			t.Run(name+"/"+when, func(t *testing.T) {
				t.Parallel()
				ctx := awaitCtx(t)
				s := beginRemoteSend(t, ctx, false, toBank("target", 7))
				cell := &leavingCell{Cell: s.source.another(), recorded: make(chan error, 1)}
				bank := &slowBank{CommandServiceClient: s.direct, decideFirst: decideFirst, asked: make(chan struct{}), answer: make(chan struct{})}
				leaving, _ := s.releaseOn(t, newFixtureFor(s.source.db, func() urdr.Cell { return cell }), handle, bank)
				run(t, leaving.app)
				answered := sync.OnceFunc(func() { close(bank.answer) })
				t.Cleanup(answered)
				select {
				case <-bank.asked:
				case <-ctx.Done():
					t.Fatal("the process does not finish the send")
				}
				if _, err := cell.ReleaseGrant(ctx, v.ReleaseGrantRequest_builder{Subscriber: "payments", GrantId: *cell.grant.Load()}.Build()); err != nil {
					t.Fatal(err)
				}
				other, action := s.release(t, handle, s.direct)
				run(t, other.app)
				if err := action.Await(ctx, s.event); err != nil {
					t.Fatal(err, action.Err())
				}
				answered()
				select {
				case err := <-cell.recorded:
					if err == nil {
						t.Error("the Cell took a decision from a process without a grant")
					}
				case <-ctx.Done():
					t.Fatal("the first process did not try to record its decision")
				}
				if bank, vault := accountBalance(t, s.bank.cell, "target"), accountBalance(t, s.vault.cell, "target"); bank != 7 || vault != 0 {
					t.Errorf("the bank has %d and the vault %d, want 7 and 0", bank, vault)
				}
			})
		}
	}
}

// refusingBank cannot tell about one account.
type refusingBank struct {
	urdrv1connect.CommandServiceClient
	account string
	down    atomic.Bool
}

func (b *refusingBank) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	req := new(testv1.DepositRequest)
	if err := proto.Unmarshal(r.GetRequest(), req); err != nil {
		return nil, err
	}
	if b.down.Load() && req.GetAccountId() == b.account {
		return nil, connect.NewError(connect.CodeUnavailable, "not now")
	}
	return b.CommandServiceClient.ExecuteCommand(ctx, r)
}

// TestAnEventWaitsForAllItsFormerSends has several sends of which one cannot be
// finished yet. A handler that gives up does not pass the event before.
func TestAnEventWaitsForAllItsFormerSends(t *testing.T) {
	t.Parallel()
	giveUp := func(context.Context, *remoteRelease, urdr.ActionContext) error {
		return urdr.Skip(errors.New("not needed"))
	}
	for name, c := range map[string]struct {
		next remoteHandler
		on   []urdr.ActionOption
	}{
		"no send":          {toNobody, nil},
		"handler gives up": {giveUp, []urdr.ActionOption{urdr.WithOptionalProcessing()}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			setup := remoteSetup{group: []urdr.GroupOption{urdr.WithMaxBackoff(10 * time.Millisecond)}, on: c.on}
			s := beginRemoteSend(t, ctx, false, toThree, setup)
			bank := &refusingBank{CommandServiceClient: s.direct, account: "b"}
			bank.down.Store(true)
			next, action := s.release(t, c.next, bank)
			run(t, next.app)
			eventually(t, "the event waits for the bank", func() bool { return action.Err() != nil })
			if open, err := operatorClient(t, next.app).ListPendingSends(ctx, &v.ListPendingSendsRequest{}); err != nil || len(open.GetSends()) == 0 {
				t.Fatalf("pending sends: %v, %v, want the one that failed", open, err)
			}
			bank.down.Store(false)
			if err := action.Await(ctx, s.event); err != nil {
				t.Fatal(err, action.Err())
			}
			for _, account := range []string{"a", "b", "c"} {
				if got := accountBalance(t, s.bank.cell, account); got != 7 {
					t.Errorf("account %s has %d, want 7", account, got)
				}
			}
		})
	}
}

// TestAnEventIsSkippedWithItsFormerSend skips an event of which one send cannot be
// finished. An operator does, or WithGiveUpAfter. The event goes on without it.
func TestAnEventIsSkippedWithItsFormerSend(t *testing.T) {
	t.Parallel()
	for name, group := range map[string][]urdr.GroupOption{
		"an operator":     {urdr.WithMaxRetries(0)},
		"WithGiveUpAfter": {urdr.WithGiveUpAfter(time.Millisecond), urdr.WithMaxBackoff(10 * time.Millisecond)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			s := beginRemoteSend(t, ctx, false, toThree, remoteSetup{group: group, on: []urdr.ActionOption{urdr.WithOptionalProcessing()}})
			bank := &refusingBank{CommandServiceClient: s.direct, account: "b"}
			bank.down.Store(true)
			next, action := s.release(t, toNobody, bank)
			run(t, next.app)
			if name == "an operator" {
				eventually(t, "the event waits for the bank", func() bool { return action.Err() != nil })
				if err := ops.SkipFailed(urdr.WithActor(ctx, "ops"), action, endOf(t, s.event)); err != nil {
					t.Fatal(err)
				}
			}
			if err := action.Await(ctx, s.event); err != nil {
				t.Fatal(err, action.Err())
			}
			if open, err := operatorClient(t, next.app).ListPendingSends(ctx, &v.ListPendingSendsRequest{}); err != nil || len(open.GetSends()) != 0 {
				t.Errorf("pending sends of a skipped event: %v, %v", open, err)
			}
			if got := accountBalance(t, s.bank.cell, "b"); got != 0 {
				t.Errorf("account b has %d, want nothing", got)
			}
		})
	}
}

// TestARemoteCommandBelongsToItsApp keeps a destination from being unknown to
// the App whose Action sends to it.
func TestARemoteCommandBelongsToItsApp(t *testing.T) {
	t.Parallel()
	bank := fakeBank{err: errors.New("asked")}
	other := remoteTo(urdr.New(urdrtest.NewCluster()), "bank", bank)
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	action := urdr.NewAction(app, "payments")
	urdr.On(action, accounts, (*testv1.AccountEvent).GetOpened, "pay", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Opened) error {
		_, err := other.Send(ctx, a, "credit", depositReq("target", 1))
		return err
	})
	res := urdrtest.React(t, action, accounts, accountEvent("1", opened))
	wantCode(t, res.Err, connect.CodeFailedPrecondition)

	remoteTo(app, "bank", bank)
	remoteTo(app, "vault", bank) // The same RPC of another application.
	if p := fmt.Sprint(panics(func() { remoteTo(app, "bank", bank) })); !strings.Contains(p, "already registered") {
		t.Errorf("a second registration panics with %q", p)
	}
	run(t, app)()
	if p := fmt.Sprint(panics(func() { remoteTo(app, "late", bank) })); !strings.Contains(p, "after Run started") {
		t.Errorf("a late registration panics with %q", p)
	}
}
