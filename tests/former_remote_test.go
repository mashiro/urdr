package urdr_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// remoteRelease is a release whose Action "payments" sends to two other
// applications for each deposit on the source.
type remoteRelease struct {
	*fixture
	bank, vault *depositRemote
}

type remoteHandler func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error

// remoteSends are the applications of one test, and the connections to them.
type remoteSends struct {
	source      *fixture
	bank, vault *fixture
	// lost is the connection to the bank that loses the first answer.
	lost            *loseFirst
	direct, toVault urdrv1connect.CommandServiceClient
	event           string
}

func remoteTo(name string, commands urdrv1connect.CommandServiceClient) *depositRemote {
	return urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](name, urdrtestv1connect.AccountServiceDepositProcedure, commands, (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)
}

// loseFirst loses the answer to the first command, whatever it is, or the
// command itself. That one can still arrive later.
type loseFirst struct {
	urdrv1connect.CommandServiceClient
	arrives bool
	lost    atomic.Bool
	late    *v.ExecuteCommandRequest
}

func (c *loseFirst) ExecuteCommand(ctx context.Context, r *v.ExecuteCommandRequest) (*v.ExecuteCommandResponse, error) {
	if c.lost.Swap(true) {
		return c.CommandServiceClient.ExecuteCommand(ctx, r)
	}
	c.late = r
	if c.arrives {
		_, _ = c.CommandServiceClient.ExecuteCommand(ctx, r)
	}
	return nil, connect.NewError(connect.CodeUnavailable, "lost")
}

// release makes a release that is not started yet.
func (s *remoteSends) release(handle remoteHandler, commands urdrv1connect.CommandServiceClient, former ...urdr.FormerRemote) (*remoteRelease, *urdr.Action) {
	r := &remoteRelease{fixture: newFixtureFor(s.source.db, s.source.another), bank: remoteTo("bank", commands), vault: remoteTo("vault", s.toVault)}
	action := urdr.NewAction(r.app, "payments", urdr.WithFormerRemotes(former...))
	urdr.On(action, r.accounts, (*testv1.AccountEvent).GetDeposited, "pay", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error { return handle(ctx, r, a) })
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

func toNobody(context.Context, *remoteRelease, urdr.ActionContext) error { return nil }

// begin has a former release send once and stop without the answer. The request
// was decided, or it did not arrive.
func beginRemoteSend(t *testing.T, ctx context.Context, arrived bool, send remoteHandler) *remoteSends {
	t.Helper()
	s := &remoteSends{source: newFixture(t), bank: newFixture(t), vault: newFixture(t)}
	s.bank.migrate(t)
	s.vault.migrate(t)
	s.direct, s.toVault = depositEndpoint(t, s.bank), depositEndpoint(t, s.vault)
	s.lost = &loseFirst{CommandServiceClient: s.direct, arrives: arrived}
	failed := make(chan error, 1)
	former, _ := s.release(func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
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
		// registered tells that the next release names the former destination.
		registered bool
		// target is the balance in the bank in the end, and other the one in the vault.
		target int64
	}{
		"the same request":    {toBank("target", 7), toBank("target", 7), false, 7},
		"another amount":      {toBank("target", 7), toBank("target", 70), false, 7},
		"another target":      {toBank("target", 7), toBank("elsewhere", 7), false, 7},
		"another destination": {toBank("target", 7), toVault, true, 7},
		"no send":             {toBank("target", 7), toNobody, true, 7},
		"no send, rejected":   {toBank("target", -1), toNobody, true, 0},
		"one item less": {
			func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
				_, err := r.bank.SendItem(ctx, a, "credit", "a", depositReq("target", 7))
				return err
			},
			func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
				_, err := r.bank.SendItem(ctx, a, "credit", "b", depositReq("target", 1))
				return err
			}, false, 8,
		},
	} {
		for how, arrived := range map[string]bool{"decided": true, "lost on the way": false} {
			t.Run(name+"/"+how, func(t *testing.T) {
				t.Parallel()
				ctx := awaitCtx(t)
				s := beginRemoteSend(t, ctx, arrived, c.former)
				var former []urdr.FormerRemote
				if c.registered {
					former = append(former, remoteTo("bank", s.direct))
				}
				next, action := s.release(c.next, s.direct, former...)
				if c.registered {
					if err := ops.CheckFormerRemotes(ctx, action); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), `"bank"`) {
						t.Errorf("the check before the send is done = %v, want one that names the bank", err)
					}
				}
				urdrtest.Run(t, next.app)
				if err := action.Await(ctx, s.event); err != nil {
					t.Fatal(err, action.Err())
				}
				if err := ops.CheckFormerRemotes(ctx, action); err != nil {
					t.Errorf("the check after the send is done = %v", err)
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
			unaware, action := s.release(next, s.direct)
			stop := run(t, unaware.app)
			eventually(t, "the event waits with the reason", func() bool {
				err := action.Err()
				return err != nil && strings.Contains(err.Error(), "WithFormerRemotes") && strings.Contains(err.Error(), `"bank"`)
			})
			if send := onlyPendingSend(t, unaware.app); send.GetDestination() != "bank" || send.GetProcedure() != urdrtestv1connect.AccountServiceDepositProcedure {
				t.Errorf("the pending send = %v", send)
			}
			stop()
			aware, action := s.release(next, s.direct, remoteTo("bank", s.direct))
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
	next, action := s.release(func(context.Context, *remoteRelease, urdr.ActionContext) error {
		if got := accountBalance(t, s.bank.cell, "target"); got != 0 {
			t.Errorf("the bank has %d before the handler is done", got)
		}
		if runs++; runs < 3 {
			return errors.New("not yet")
		}
		return nil
	}, s.direct, remoteTo("bank", s.direct))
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
	next, _ := s.release(func(ctx context.Context, r *remoteRelease, a urdr.ActionContext) error {
		sent <- toVault(ctx, r, a)
		<-ctx.Done()
		return ctx.Err()
	}, s.direct, remoteTo("bank", s.direct))
	stop := run(t, next.app)
	err := answer(ctx, sent)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	calls := &loseEffectReply{CommandServiceClient: s.direct}
	calls.calls.Store(1)
	back, action := s.release(toBank("target", 7), calls)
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
	next, action := s.release(toNobody, s.direct, remoteTo("bank", forgetful))
	run(t, next.app)
	eventually(t, "the event waits with the reason", func() bool {
		return urdr.ReasonOf(action.Err()) == urdr.ReasonResendExpired && strings.Contains(action.Err().Error(), `"credit"`)
	})
	onlyPendingSend(t, next.app)
	if n := forgetful.executed.Load(); n != 0 {
		t.Errorf("%d more executions, want none", n)
	}
}
