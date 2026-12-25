package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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
	"github.com/mashiro/urdr/internal/cellstate"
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
			var calls atomic.Int32
			var firstID string
			remote := urdr.NewRemoteCommand[*testv1.DepositRequest, *testv1.DepositResponse]("ledger.deposit", urdrtestv1connect.AccountServiceDepositProcedure, calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
				res, err := respond(ctx, req)
				if calls.Add(1) == 1 {
					firstID = req.GetCommandId()
					if err != nil {
						return nil, err
					}
					if timeout {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, connect.NewError(connect.CodeUnavailable, "response lost after commit")
				}
				if req.GetCommandId() != firstID {
					return nil, errors.New("retry changed identity")
				}
				return res, err
			}, depositCommands(destination)), (*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId, urdr.WithRemoteTimeout(100*time.Millisecond))
			r := urdr.NewReactor(source.app, "replicate")
			urdr.ReactTo(r, source.accounts, (*testv1.AccountEvent).GetDeposited,
				func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
					req := depositReq(re.ID, d.GetAmount())
					_, rejected, err := remote.Send(ctx, re, "deposit", req)
					if req.GetCommandId() != "" {
						return errors.New("mutated caller's request")
					}
					if rejected != nil {
						return rejected
					}
					return err
				})
			runSourceDeposit(t, source)
			// A busy machine can time out later calls too: each is one more
			// call under the same id, which the destination answers from its
			// record.
			if calls.Load() < 2 {
				t.Fatalf("calls = %d, want the lost reply retried", calls.Load())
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
	remote := urdr.NewRemoteCommand[*testv1.WithdrawRequest, *testv1.WithdrawResponse]("ledger.withdraw", urdrtestv1connect.AccountServiceWithdrawProcedure, commands, (*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId)
	var rejected atomic.Int32
	r := urdr.NewReactor(source.app, "reserve")
	urdr.ReactTo(r, source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			_, decision, err := remote.Send(ctx, re, "reserve", withdrawReq(re.ID, d.GetAmount()))
			if err != nil {
				return err
			}
			if decision == nil || decision.Code() != connect.CodeFailedPrecondition {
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
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination)))
	delivered := make(chan struct{})
	urdr.ReactTo(urdr.NewReactor(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			_, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
			if err != nil {
				return err
			}
			if decision != nil {
				return decision
			}
			close(delivered)
			<-ctx.Done()
			return ctx.Err()
		})
	stopAfterDelivery(t, source, delivered)

	app := urdr.New(source.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.ReactTo(urdr.NewReactor(app, "transfer"), accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			_, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
			if decision != nil {
				return decision
			}
			return err
		})
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if calls.Load() != 1 || countEvents(t, destination.cell) != 1 {
		t.Fatalf("delivery repeated after restart: calls=%d", calls.Load())
	}
}

func TestNamedRemoteEffectsSeparateReactorsAndRejectChangedPayload(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var calls, changed atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination)))
	for _, name := range []string{"one", "two"} {
		urdr.ReactTo(urdr.NewReactor(source.app, name), source.accounts, (*testv1.AccountEvent).GetDeposited,
			func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
				_, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
				if err != nil {
					return err
				}
				if decision != nil {
					return decision
				}
				_, decision, err = remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()+1))
				if err == nil || decision != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
					return errors.New("changed request was not rejected before delivery")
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
	remote := testv1.NewAccountServiceDepositRemote(urdrtest.Destination(func(_ context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls++
		if req.GetCommandId() == "" || req.GetAmount() != 10 {
			t.Fatalf("request = %v", req)
		}
		return testv1.DepositResponse_builder{Version: 1}.Build(), nil
	}))
	reactor := urdr.NewReactor(app, "replicate")
	urdr.ReactTo(reactor, accounts, (*testv1.AccountEvent).GetDeposited, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
		_, decision, err := remote.Send(ctx, r, "credit", depositReq(r.ID, d.GetAmount()))
		if decision != nil {
			return decision
		}
		return err
	})
	e := urdr.Envelope[*testv1.AccountEvent]{ID: "1", Version: 1, Metadata: urdr.Metadata{RunID: "run-1"}, Event: testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 10}.Build()}.Build()}
	got := urdrtest.React(t, reactor, accounts, e)
	if got.Err != nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, got.Err)
	}
}

// A rejection is recorded under the id the reaction gives its command, so a
// retry replays it: a reaction that expects none gives up on the event.
func TestSendAcceptedSkipsTheEventOnARejection(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	commands := urdr.NewCommandService(testv1.ServeAccountServiceWithdraw(destination.withdraw, testv1.RespondAccountServiceWithdraw(destination.withdraw)))
	remote := urdr.NewRemoteCommand[*testv1.WithdrawRequest, *testv1.WithdrawResponse]("ledger.withdraw", urdrtestv1connect.AccountServiceWithdrawProcedure, commands, (*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId)
	var local, away atomic.Int32
	overdraw := urdr.NewReactor(source.app, "overdraw")
	urdr.ReactTo(overdraw, source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			local.Add(1)
			return source.withdraw.SendAccepted(ctx, re, withdrawReq(re.ID, d.GetAmount()+1))
		})
	reserve := urdr.NewReactor(source.app, "reserve")
	urdr.ReactTo(reserve, source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			away.Add(1)
			return remote.SendAccepted(ctx, re, "reserve", withdrawReq(re.ID, d.GetAmount()))
		})
	runSourceDeposit(t, source)
	if local.Load() != 1 || away.Load() != 1 {
		t.Errorf("reactions ran %d and %d times, want once each", local.Load(), away.Load())
	}
}

// Without a database, a rejected SendAccepted is a skip too.
func TestSendAcceptedSkipsInAReactionTest(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	overdraw := urdr.NewReactor(f.app, "overdraw")
	urdr.ReactTo(overdraw, f.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			return f.withdraw.SendAccepted(ctx, re, withdrawReq(re.ID, d.GetAmount()))
		})
	event := urdr.Envelope[*testv1.AccountEvent]{ID: "1", Version: 1, Event: testv1.Deposited_builder{Amount: 1}.AccountEvent()}
	if got := urdrtest.React(t, overdraw, f.accounts, event); got.Err != nil || got.Skipped != "" {
		t.Fatalf("accepted: err %v, skipped %q", got.Err, got.Skipped)
	}
	got := urdrtest.React(t, overdraw, f.accounts, event, urdrtest.Rejecting[*testv1.WithdrawRequest](connect.CodeFailedPrecondition))
	if got.Err != nil || !strings.Contains(got.Skipped, "rejected") {
		t.Fatalf("rejected: err %v, skipped %q", got.Err, got.Skipped)
	}
}

// A request and its response are recorded so that a reaction that runs
// again sends what it sent, and does not call the destination again. A
// reaction that finishes has nothing to run again, so it writes neither,
// and forgets no step with its progress; one that fails after the response
// keeps both.
func TestRemoteCommandRecordsItsStepsOnlyForAReactionThatDoesNotFinish(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	spy := &stepSpy{Cell: source.cell}
	source = newFixtureFor(source.db, func() urdr.Cell { return spy })
	destination.migrate(t)
	var calls, fails atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	}, depositCommands(destination)))
	urdr.ReactTo(urdr.NewReactor(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			res, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
			if err != nil {
				return err
			}
			if decision != nil {
				return decision
			}
			if res.GetVersion() != 1 {
				return fmt.Errorf("the response has version %d, want 1", res.GetVersion())
			}
			// The second deposit's reaction fails once after its response.
			if d.GetAmount() == 20 && fails.Add(1) == 1 {
				return errors.New("failed after the response")
			}
			return nil
		})
	source.migrate(t)
	urdrtest.Run(t, source.app)

	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	if got, forgot, events := spy.puts.Load(), spy.deletes.Load(), countEvents(t, destination.cell); got != 0 || forgot != 0 || events != 1 {
		t.Fatalf("a send in a reaction that finished wrote %d steps and forgot steps %d times for %d events of the destination, want no step and one event", got, forgot, events)
	}
	calls.Store(1)
	if _, err := source.deposit.Execute(t.Context(), depositReq("2", 20)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	if got := spy.puts.Load(); got != 2 || calls.Load() != 2 || fails.Load() != 2 {
		t.Fatalf("a send in a reaction that failed after it wrote %d steps in %d calls and %d runs, want the request and the response, one call and two runs",
			got, calls.Load()-1, fails.Load())
	}
	waitForStepCleanup(t, source.cell, "transfer")
}

// A reaction that runs again with nothing recorded (a process that stopped
// before the reactor's progress was recorded) sends its request again under
// the command id, and the destination answers from its record with the
// response it gave.
func TestRemoteCommandSentAgainGetsTheResponseTheDestinationRecorded(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var mu sync.Mutex
	var requests []*testv1.DepositRequest
	var responses []*testv1.DepositResponse
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		res, err := testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
		if err == nil {
			mu.Lock()
			requests, responses = append(requests, req), append(responses, res)
			mu.Unlock()
		}
		return res, err
	}, depositCommands(destination)))
	delivered := make(chan struct{})
	urdr.ReactTo(urdr.NewReactor(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			if err := remote.SendAccepted(ctx, re, "credit", depositReq(re.ID, d.GetAmount())); err != nil {
				return err
			}
			close(delivered)
			<-ctx.Done()
			return ctx.Err()
		})
	stopAfterDelivery(t, source, delivered)

	// The reaction that was stopped recorded its request and its response;
	// a process that stops with no time for that leaves nothing.
	clearSteps(t, source.cell)
	app := urdr.New(source.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var again *testv1.DepositResponse
	urdr.ReactTo(urdr.NewReactor(app, "transfer"), accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			res, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()))
			if decision != nil {
				return decision
			}
			again = res
			return err
		})
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	mu.Lock()
	defer mu.Unlock()
	if len(requests) < 2 || countEvents(t, destination.cell) != 1 {
		t.Fatalf("calls = %d and the destination's events = %d, want the request sent again and one event", len(requests), countEvents(t, destination.cell))
	}
	for i := 1; i < len(requests); i++ {
		if !proto.Equal(requests[i], requests[0]) || !proto.Equal(responses[i], responses[0]) {
			t.Fatalf("call %d sent %v and got %v, want the first call's %v and %v", i+1, requests[i], responses[i], requests[0], responses[0])
		}
	}
	if !proto.Equal(again, responses[0]) || responses[0].GetVersion() != 1 || responses[0].GetToken() == "" {
		t.Fatalf("the reaction run again got %v, want the first response %v", again, responses[0])
	}
}

// A reaction that runs again with nothing recorded and makes another
// request (it reads something that changed) does not get the first
// request's outcome as its own, nor a rejection to act on: the destination
// holds the command id for the request it took, and the send fails. What
// tells the send so crosses an RPC, and a service that forwards it.
func TestRemoteCommandChangedWhenSentAgainFails(t *testing.T) {
	t.Parallel()
	for name, reach := range map[string]func(*testing.T, *fixture) urdrv1connect.CommandServiceClient{
		"in the process": func(_ *testing.T, d *fixture) urdrv1connect.CommandServiceClient { return depositCommands(d) },
		"over an RPC":    depositEndpoint,
		"forwarded": func(t *testing.T, d *fixture) urdrv1connect.CommandServiceClient {
			return commandEndpoint(t, urdr.NewCommandService(testv1.ForwardAccountServiceDeposit(depositEndpoint(t, d), urdr.AllowEveryone)))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source, destination := newFixture(t), newFixture(t)
			destination.migrate(t)
			changedWhenSentAgain(t, source, reach(t, destination), destination)
		})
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

func changedWhenSentAgain(t *testing.T, source *fixture, commands urdrv1connect.CommandServiceClient, destination *fixture) {
	remote := testv1.NewAccountServiceDepositRemote(commands)
	delivered := make(chan struct{})
	urdr.ReactTo(urdr.NewReactor(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			if err := remote.SendAccepted(ctx, re, "credit", depositReq(re.ID, d.GetAmount())); err != nil {
				return err
			}
			close(delivered)
			<-ctx.Done()
			return ctx.Err()
		})
	stopAfterDelivery(t, source, delivered)

	// A process that stops with no time to record its steps leaves none.
	clearSteps(t, source.cell)
	app := urdr.New(source.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var mu sync.Mutex
	var decisions []*connect.Error
	var errs []error
	urdr.ReactTo(urdr.NewReactor(app, "transfer"), accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			_, decision, err := remote.Send(ctx, re, "credit", depositReq(re.ID, d.GetAmount()+1))
			mu.Lock()
			decisions, errs = append(decisions, decision), append(errs, err)
			mu.Unlock()
			return nil
		})
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	mu.Lock()
	defer mu.Unlock()
	if len(errs) != 1 || decisions[0] != nil || connect.CodeOf(errs[0]) != connect.CodeFailedPrecondition || !strings.Contains(errs[0].Error(), "changed its request") {
		t.Fatalf("the changed request sent again = rejections %v, errors %v; want one error that it changed, FailedPrecondition", decisions, errs)
	}
	if events := countEvents(t, destination.cell); events != 1 {
		t.Fatalf("the destination's events = %d, want the first request's one", events)
	}
}

// A reaction sends remote commands of different effects at once: each is
// delivered once and recorded as its own step, and the reaction that fails
// after them and runs again sends none of them a second time.
func TestAReactionSendsRemoteCommandsAtOnce(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	const sends = 4
	var calls atomic.Int32
	inFlight := make(chan struct{}, sends)
	all := make(chan struct{})
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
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
	urdr.ReactTo(urdr.NewReactor(source.app, "transfer"), source.accounts, (*testv1.AccountEvent).GetDeposited,
		func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
			errs := make(chan error, sends)
			for i := range sends {
				go func() {
					_, decision, err := remote.Send(ctx, re, fmt.Sprintf("credit/%d", i), depositReq(fmt.Sprintf("%s-%d", re.ID, i), d.GetAmount()))
					if err == nil && decision != nil {
						err = decision
					}
					errs <- err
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

type stepSpy struct {
	urdr.Cell
	puts, deletes atomic.Int32
}

func (s *stepSpy) count(changes []*v.StateChange) {
	for _, change := range changes {
		if strings.HasPrefix(change.GetKey(), "step/") {
			if change.GetDelete() {
				s.deletes.Add(1)
			} else {
				s.puts.Add(1)
			}
		}
	}
}

func (s *stepSpy) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	s.count(r.GetChanges())
	return s.Cell.ApplyState(ctx, r)
}

func (s *stepSpy) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	s.count(r.GetChanges())
	return s.Cell.ApplyDelivery(ctx, r)
}

func clearSteps(t *testing.T, c urdr.Cell) {
	t.Helper()
	n := 0
	for j := range c.Shards() {
		err := cellstate.Walk(t.Context(), c, j, "step/", func(e *v.StateEntry) error {
			n++
			return cellstate.Apply(t.Context(), c, j, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != 2 {
		t.Fatalf("cleared %d steps, want request and response", n)
	}
}

// passedCell counts how often each event was found to be done.
type passedCell struct {
	urdr.Cell
	mu   sync.Mutex
	done map[string]int
}

func (c *passedCell) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	out, err := c.Cell.PassedEvent(ctx, r)
	if err == nil && out.GetPassed() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.done[r.GetPosition()]++
	}
	return out, err
}

func (c *passedCell) counts(positions []string) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var n []int
	for _, p := range positions {
		n = append(n, c.done[p])
	}
	return n
}

// TestASkippedDeliveryLeavesNoRequest loses every response of a destination
// and skips the events. Later sends ask once whether each event is done and
// then forget its request.
func TestASkippedDeliveryLeavesNoRequest(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	remote := testv1.NewAccountServiceDepositRemote(calling(func(context.Context, *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		return nil, errNoResponse
	}, depositCommands(destination)))
	cell := &passedCell{Cell: source.cell, done: map[string]int{}}
	source = newFixtureFor(source.db, func() urdr.Cell { return cell })
	var mu sync.Mutex
	var positions []string
	urdr.Observe(urdr.NewReactor(source.app, "sender"), source.accounts, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
		_, _, err := remote.SendDelivery(ctx, d, "copy", depositReq("x", 1))
		if err == nil {
			t.Error("a send without a response succeeded")
		}
		mu.Lock()
		defer mu.Unlock()
		positions = append(positions, d.Position)
		return urdr.Skip(err)
	})
	source.migrate(t)
	urdrtest.Run(t, source.app)
	send := func(id string) {
		t.Helper()
		if _, err := source.deposit.Execute(t.Context(), depositReq(id, 1)); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, source.app)
	}
	for _, id := range []string{"1", "2", "3"} {
		send(id)
	}
	mu.Lock()
	first := slices.Clone(positions)
	mu.Unlock()
	eventually(t, "the first events are found done", func() bool {
		send("later")
		return !slices.Contains(cell.counts(first), 0)
	})
	asked := cell.counts(first)
	mu.Lock()
	later := slices.Clone(positions[len(first):])
	mu.Unlock()
	eventually(t, "the later events are found done", func() bool {
		send("later")
		return !slices.Contains(cell.counts(later), 0)
	})
	if again := cell.counts(first); !slices.Equal(again, asked) {
		t.Errorf("the first requests are still held: asked %v times, then %v", asked, again)
	}
}

// TestASendIsNotRepeatedAfterTheDestinationForgot stops the source with
// nothing recorded, after a destination that forgets took the request. A new
// process prepares the request again, but not for a later time.
func TestASendIsNotRepeatedAfterTheDestinationForgot(t *testing.T) {
	t.Parallel()
	source := newFixture(t)
	base := newRetainingFixture(t, time.Hour)
	cell := &restoredCell{Cell: base.cell}
	destination := newFixtureFor(base.db, func() urdr.Cell { return cell })
	destination.migrate(t)
	var mu sync.Mutex
	var sent []*testv1.DepositRequest
	respond := testv1.RespondAccountServiceDeposit(destination.deposit)
	remote := testv1.NewAccountServiceDepositRemote(calling(func(ctx context.Context, r *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		mu.Lock()
		sent = append(sent, r)
		mu.Unlock()
		return respond(ctx, r)
	}, depositCommands(destination)), urdr.WithRemoteRetention(3*time.Second))
	delivered := make(chan struct{})
	urdr.React(urdr.NewReactor(source.app, "sender"), source.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if err := remote.SendAccepted(ctx, re, "copy", depositReq("x", 1)); err != nil {
			return err
		}
		close(delivered)
		<-ctx.Done()
		return ctx.Err()
	})
	stopAfterDelivery(t, source, delivered)
	clearSteps(t, source.cell)

	first := sent[0]
	cell.forget = first.GetCommandId()
	time.Sleep(time.Until(first.GetResend().GetDecideBefore().AsTime()) + 10*time.Millisecond)
	next := newFixtureFor(source.db, source.another)
	refused := make(chan error, 1)
	urdr.React(urdr.NewReactor(next.app, "sender"), next.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		_, _, err := remote.Send(ctx, re, "copy", depositReq("x", 1))
		refused <- err
		return urdr.Skip(err)
	})
	urdrtest.Run(t, next.app)
	wantReason(t, <-refused, urdr.ReasonResendUndecided)
	urdrtest.Settle(t, next.app)
	if n := countEvents(t, base.cell); n != 1 {
		t.Errorf("the destination has %d events, want 1", n)
	}
	if a, b := first.GetResend().GetDecideBefore(), sent[1].GetResend().GetDecideBefore(); !proto.Equal(a, b) {
		t.Errorf("the attempts may be decided until %v and %v", a.AsTime(), b.AsTime())
	}
}
