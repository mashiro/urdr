package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/gen/urdrtest/v1/urdrtestv1connect"
	"github.com/mashiro/urdr/urdrtest"
)

// runSourceDeposit starts the source and waits for its reactions to a deposit.
func runSourceDeposit(t *testing.T, source *fixture) {
	t.Helper()
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
}

func TestRemoteCommandRetriesLostReplyWithoutRepeatingWrite(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprintf("timeout=%v", timeout), func(t *testing.T) {
			source, destination := newFixture(t), newFixture(t)
			destination.migrate(t)
			respond := testv1.RespondAccountServiceDeposit(destination.deposit)
			var calls, runs atomic.Int32
			remote := urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse](source.app, "ledger.deposit", urdrtestv1connect.AccountServiceDepositProcedure, calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
				res, err := respond(ctx, req)
				if calls.Add(1) == 1 {
					if err != nil {
						return nil, err
					}
					if timeout {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, connect.NewError(connect.CodeUnavailable, "response lost after commit")
				}
				return res, err
			}, depositCommands(destination)), (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId, urdr.WithRemoteTimeout(100*time.Millisecond))
			r := urdr.NewAction(source.app, "replicate")
			urdr.On(r, source.accounts, (*testv1.AccountEvent).GetDeposited, "reserve/deposited",
				func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
					runs.Add(1)
					req := depositReq(re.ID, d.GetAmount())
					err := remote.SendAccepted(ctx, re, "deposit", req)
					if req.GetCommandId() != "" {
						return errors.New("mutated caller's request")
					}
					return err
				})
			runSourceDeposit(t, source)
			// The retry looks the decision up instead of sending again.
			if runs.Load() < 2 || calls.Load() != 1 {
				t.Fatalf("%d runs and %d calls, want the event retried with one call", runs.Load(), calls.Load())
			}
			if n := countEvents(t, destination.cell); n != 1 {
				t.Fatalf("destination events = %d", n)
			}
		})
	}
}

func TestRemoteCommandSeparatesBusinessRejection(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	commands := urdr.NewCommandService(testv1.ServeAccountServiceWithdraw(destination.withdraw, testv1.RespondAccountServiceWithdraw(destination.withdraw)))
	remote := urdr.NewRemoteCommand[*testv1.WithdrawRequest, *testv1.WithdrawResponse](source.app, "ledger.withdraw", urdrtestv1connect.AccountServiceWithdrawProcedure, commands, (*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId)
	var rejected atomic.Int32
	r := urdr.NewAction(source.app, "reserve")
	urdr.On(r, source.accounts, (*testv1.AccountEvent).GetDeposited, "reserve/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			decision, err := remote.Send(ctx, re, "reserve", withdrawReq(re.ID, d.GetAmount()))
			if err != nil {
				return err
			}
			if decision.GetOutcome() != v.Decision_OUTCOME_REJECTED {
				return errors.New("missing business rejection")
			}
			rejected.Add(1)
			return nil
		})
	runSourceDeposit(t, source)
	if rejected.Load() != 1 {
		t.Fatalf("rejections = %d", rejected.Load())
	}
	if n := countEvents(t, destination.cell); n != 0 {
		t.Fatalf("destination events = %d", n)
	}
}

// stopAfterDelivery stops the source after the deposit reaches the destination
// but before the reaction records its progress.
func stopAfterDelivery(t *testing.T, source *fixture, delivered <-chan struct{}) {
	t.Helper()
	source.migrate(t)
	stop := runContext(t.Context(), t, source.app)
	defer stop()
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-t.Context().Done():
		t.Fatal("delivery did not complete")
	}
}

func TestRemoteCommandRestartsAfterDelivery(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var calls atomic.Int32
	bank := calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination))
	remote := testv1.NewAccountServiceDepositRemote(source.app, bank)
	delivered := make(chan struct{})
	urdr.On(urdr.NewAction(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited, "transfer/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			if err := remote.SendAccepted(ctx, re, "credit", depositReq(re.ID, d.GetAmount())); err != nil {
				return err
			}
			close(delivered)
			<-ctx.Done()
			return ctx.Err()
		})
	stopAfterDelivery(t, source, delivered)

	app := urdr.New(source.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	remote = testv1.NewAccountServiceDepositRemote(app, bank)
	urdr.On(urdr.NewAction(app, "transfer"), accounts, (*testv1.AccountEvent).GetDeposited, "transfer/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			return remote.SendAccepted(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
		})
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if calls.Load() != 1 || countEvents(t, destination.cell) != 1 {
		t.Fatalf("delivery repeated after restart: calls=%d", calls.Load())
	}
}

func TestNamedRemoteEffectsSeparateActionsAndHappenOnce(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var calls, changed atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(source.app, calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination)))
	for _, name := range []string{"one", "two"} {
		urdr.On(urdr.NewAction(source.app, name), source.accounts, (*testv1.AccountEvent).GetDeposited, name+"/deposited",
			func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
				if err := remote.SendAccepted(ctx, re, "credit", depositReq(re.ID, d.GetAmount())); err != nil {
					return err
				}
				decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()+1))
				if decision != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
					return errors.New("a second send of the effect was not refused before delivery")
				}
				changed.Add(1)
				return nil
			})
	}
	runSourceDeposit(t, source)
	if calls.Load() != 2 || changed.Load() != 2 || countEvents(t, destination.cell) != 2 {
		t.Fatalf("effects collided or changed: calls=%d changed=%d", calls.Load(), changed.Load())
	}
}

func TestRemoteCommandWithFakeClientNeedsNoDatabase(t *testing.T) {
	app := urdr.New(urdrtest.NewCluster())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	calls := 0
	remote := testv1.NewAccountServiceDepositRemote(app, urdrtest.Destination(func(_ context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls++
		if req.GetCommandId() == "" || req.GetAmount() != 10 {
			t.Fatalf("request = %v", req)
		}
		return testv1.DepositResponse_builder{Version: 1}.Build(), nil
	}))
	reactor := urdr.NewAction(app, "replicate")
	urdr.On(reactor, accounts, (*testv1.AccountEvent).GetDeposited, "replicate/deposited", func(ctx context.Context, r urdr.ActionContext, d *testv1.Deposited) error {
		return remote.SendAccepted(ctx, r, "credit", depositReq(r.ID, d.GetAmount()))
	})
	e := urdr.Envelope[*testv1.AccountEvent]{ID: "1", Version: 1, Position: "p", Metadata: urdr.Metadata{RunID: "run-1"}, Event: testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 10}.Build()}.Build()}
	got := urdrtest.React(t, reactor, accounts, e)
	if got.Err != nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, got.Err)
	}
}

// A rejection is recorded under the id of the effect, so a retry gets it again.
// An optional handler that expects none gives up on the event.
func TestSendAcceptedSkipsTheEventOnARejection(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	commands := urdr.NewCommandService(testv1.ServeAccountServiceWithdraw(destination.withdraw, testv1.RespondAccountServiceWithdraw(destination.withdraw)))
	remote := urdr.NewRemoteCommand[*testv1.WithdrawRequest, *testv1.WithdrawResponse](source.app, "ledger.withdraw", urdrtestv1connect.AccountServiceWithdrawProcedure, commands, (*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId)
	var local, away atomic.Int32
	overdraw := urdr.NewAction(source.app, "overdraw")
	urdr.On(overdraw, source.accounts, (*testv1.AccountEvent).GetDeposited, "overdraw/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			local.Add(1)
			return source.withdraw.SendAccepted(ctx, re, "withdraw", withdrawReq(re.ID, d.GetAmount()+1))
		}, urdr.WithOptionalProcessing())
	reserve := urdr.NewAction(source.app, "reserve")
	urdr.On(reserve, source.accounts, (*testv1.AccountEvent).GetDeposited, "reserve/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			away.Add(1)
			return remote.SendAccepted(ctx, re, "reserve", withdrawReq(re.ID, d.GetAmount()))
		}, urdr.WithOptionalProcessing())
	runSourceDeposit(t, source)
	if local.Load() != 1 || away.Load() != 1 {
		t.Errorf("reactions ran %d and %d times, want once each", local.Load(), away.Load())
	}
}

// Without a database, a rejected SendAccepted is a skip too.
func TestSendAcceptedSkipsWithoutADatabase(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	overdraw := urdr.NewAction(f.app, "overdraw")
	urdr.On(overdraw, f.accounts, (*testv1.AccountEvent).GetDeposited, "overdraw/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			return f.withdraw.SendAccepted(ctx, re, "withdraw", withdrawReq(re.ID, d.GetAmount()))
		}, urdr.WithOptionalProcessing())
	event := urdr.Envelope[*testv1.AccountEvent]{ID: "1", Version: 1, Position: "p", Event: testv1.Deposited_builder{Amount: 1}.AccountEvent()}
	if got := urdrtest.React(t, overdraw, f.accounts, event); got.Err != nil || got.Skipped != "" {
		t.Fatalf("accepted: err %v, skipped %q", got.Err, got.Skipped)
	}
	got := urdrtest.React(t, overdraw, f.accounts, event, urdrtest.Rejecting[*testv1.WithdrawRequest](connect.CodeFailedPrecondition))
	if got.Err != nil || !strings.Contains(got.Skipped, "rejected") {
		t.Fatalf("rejected: err %v, skipped %q", got.Err, got.Skipped)
	}
}

// depositCommands is the CommandService of an application's deposits.
func depositCommands(f *fixture) *urdr.CommandService {
	return urdr.NewCommandService(testv1.ServeAccountServiceDeposit(f.deposit, testv1.RespondAccountServiceDeposit(f.deposit)))
}

// depositEndpoint serves depositCommands over HTTP.
func depositEndpoint(t *testing.T, f *fixture) urdrv1connect.CommandServiceClient {
	t.Helper()
	return commandEndpoint(t, depositCommands(f))
}

// commandEndpoint serves a CommandService on a server of the application's own.
func commandEndpoint(t *testing.T, commands *urdr.CommandService, interceptors ...connect.ServerInterceptor) urdrv1connect.CommandServiceClient {
	t.Helper()
	server := connect.NewServer(append([]connect.ServerInterceptor{commands.Interceptor()}, interceptors...)...)
	commands.Register(server)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	httpServer := httptest.NewServer(mux)
	t.Cleanup(httpServer.Close)
	return urdrv1connect.NewCommandServiceClient(connect.NewClient(connecthttp.NewTransport(httpServer.Client(), httpServer.URL)))
}

// An Action sends remote commands of different effects at once: each is
// delivered once and recorded on its own, and the Action that fails
// after them and runs again sends none of them a second time.
func TestAnActionSendsRemoteCommandsAtOnce(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	const sends = 4
	var calls atomic.Int32
	inFlight := make(chan struct{}, sends)
	all := make(chan struct{})
	remote := testv1.NewAccountServiceDepositRemote(source.app, calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		// No call returns before every one of them is in flight.
		if calls.Add(1) == sends {
			close(all)
		}
		inFlight <- struct{}{}
		select {
		case <-all:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination)))
	var runs atomic.Int32
	urdr.On(urdr.NewAction(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited, "transfer/deposited",
		func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
			errs := make(chan error, sends)
			for i := range sends {
				go func() {
					errs <- remote.SendAccepted(ctx, re, fmt.Sprintf("credit/%d", i), depositReq(fmt.Sprintf("%s-%d", re.ID, i), d.GetAmount()))
				}()
			}
			for range sends {
				if err := <-errs; err != nil {
					return err
				}
			}
			if runs.Add(1) == 1 {
				return errors.New("the reaction fails after its sends")
			}
			return nil
		})
	runSourceDeposit(t, source)
	if runs.Load() != 2 || calls.Load() != sends {
		t.Fatalf("the reaction ran %d times and called the destination %d times, want 2 and %d", runs.Load(), calls.Load(), sends)
	}
	if n := countEvents(t, destination.cell); n != sends {
		t.Fatalf("destination events = %d, want %d", n, sends)
	}
}

// TestASendIsNotRepeatedAfterTheDestinationForgot stops the source after a
// destination that forgets took the request, and before the source got the
// reply. A new process sends the recorded request again and no other one.
func TestASendIsNotRepeatedAfterTheDestinationForgot(t *testing.T) {
	t.Parallel()
	source := newFixture(t)
	base := newRetainingFixture(t, 3*time.Second)
	cell := &restoredCell{Cell: base.cell}
	destination := newFixtureFor(base.db, func() urdr.Cell { return cell })
	destination.migrate(t)
	var mu sync.Mutex
	var sent []*testv1.DepositRequest
	respond := testv1.RespondAccountServiceDeposit(destination.deposit)
	bank := calling(func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		mu.Lock()
		sent = append(sent, r)
		first := len(sent) == 1
		mu.Unlock()
		res, err := respond(ctx, r)
		if first && err == nil {
			err = errNoResponse
		}
		return res, err
	}, depositCommands(destination))
	delivered := make(chan struct{})
	sending := func(f *fixture, sent func(context.Context, error) error) {
		remote := testv1.NewAccountServiceDepositRemote(f.app, bank)
		urdr.On(urdr.NewAction(f.app, "sender"), f.accounts, (*testv1.AccountEvent).GetDeposited, "copy", func(ctx context.Context, a urdr.ActionContext, _ *testv1.Deposited) error {
			return sent(ctx, remote.SendAccepted(ctx, a, "copy", depositReq("x", 1)))
		})
	}
	sending(source, func(ctx context.Context, err error) error {
		if err == nil {
			t.Error("a send without a response succeeded")
		}
		close(delivered)
		<-ctx.Done()
		return ctx.Err()
	})
	stopAfterDelivery(t, source, delivered)

	first := sent[0]
	cell.forget = first.GetCommandId()
	time.Sleep(time.Until(first.GetResend().GetDecideBefore().AsTime()) + 10*time.Millisecond)
	next := newFixtureFor(source.db, source.another)
	refused := make(chan error, 1)
	sending(next, func(_ context.Context, err error) error {
		select {
		case refused <- err:
		default:
		}
		return err
	})
	urdrtest.Run(t, next.app)
	wantReason(t, <-refused, urdr.ReasonResendUndecided)
	if n := countEvents(t, base.cell); n != 1 {
		t.Errorf("the destination has %d events, want 1", n)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, again := range sent[1:] {
		if !proto.Equal(first, again) {
			t.Errorf("sent %v, then %v", first, again)
		}
	}
}
