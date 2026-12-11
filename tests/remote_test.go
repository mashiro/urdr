package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
	"google.golang.org/protobuf/proto"
)

func TestRemoteCommandRetriesLostReplyWithoutRepeatingWrite(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		t.Run(fmt.Sprintf("timeout=%v", timeout), func(t *testing.T) {
			source, destination := newFixture(t), newFixture(t)
			destination.migrate(t)
			respond := testv1.RespondAccountServiceDeposit(destination.deposit)
			var calls atomic.Int32
			var firstID string
			remote := urdr.NewRemoteCommand("ledger.deposit", func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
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
			}, (*testv1.DepositRequest).SetCommandId, urdr.WithRemoteTimeout(100*time.Millisecond))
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
			source.migrate(t)
			urdrtest.Run(t, source.app)
			if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
				t.Fatal(err)
			}
			urdrtest.Settle(t, source.app)
			// A busy machine can time out later calls too: each is one more
			// call under the same id, which the destination answers from its
			// record.
			if calls.Load() < 2 {
				t.Fatalf("calls = %d, want the lost reply retried", calls.Load())
			}
			if n := countEvents(t, destination.db); n != 1 {
				t.Fatalf("destination events = %d", n)
			}
		})
	}
}

func TestRemoteCommandSeparatesBusinessRejection(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	remote := urdr.NewRemoteCommand("ledger.withdraw", testv1.RespondAccountServiceWithdraw(destination.withdraw), (*testv1.WithdrawRequest).SetCommandId)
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
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	if rejected.Load() != 1 {
		t.Fatalf("rejections = %d", rejected.Load())
	}
	if n := countEvents(t, destination.db); n != 0 {
		t.Fatalf("destination events = %d", n)
	}
}

func TestRemoteCommandRestartsAfterDelivery(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var calls atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	})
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
	source.migrate(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { source.app.Run(ctx); close(done) }()
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-t.Context().Done():
		t.Fatal("delivery did not complete")
	}
	cancel()
	<-done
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
	if calls.Load() != 1 || countEvents(t, destination.db) != 1 {
		t.Fatalf("delivery repeated after restart: calls=%d", calls.Load())
	}
}

func TestNamedRemoteEffectsSeparateReactorsAndRejectChangedPayload(t *testing.T) {
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var calls, changed atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	})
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
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	if calls.Load() != 2 || changed.Load() != 2 || countEvents(t, destination.db) != 2 {
		t.Fatalf("effects collided or changed: calls=%d changed=%d", calls.Load(), changed.Load())
	}
}

func TestRemoteCommandWithFakeClientNeedsNoDatabase(t *testing.T) {
	app := urdr.New(nil)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	calls := 0
	remote := testv1.NewAccountServiceDepositRemote(func(_ context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls++
		if req.GetCommandId() == "" || req.GetAmount() != 10 {
			t.Fatalf("request = %v", req)
		}
		return testv1.DepositResponse_builder{Version: 1}.Build(), nil
	})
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
	remote := urdr.NewRemoteCommand("ledger.withdraw", testv1.RespondAccountServiceWithdraw(destination.withdraw), (*testv1.WithdrawRequest).SetCommandId)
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
	source.migrate(t)
	urdrtest.Run(t, source.app)
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	for name, r := range map[string]*urdr.Reactor{"overdraw": overdraw, "reserve": reserve} {
		skipped, err := r.Skipped(t.Context())
		if err != nil || len(skipped) != 1 {
			t.Fatalf("%s skipped = %v, %v; want the deposit", name, skipped, err)
		}
		if !strings.Contains(skipped[0].Error, "rejected") {
			t.Errorf("%s skipped for %q, want the rejection named", name, skipped[0].Error)
		}
	}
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

// A response is recorded so that a reaction that runs again does not call
// the destination again. A reaction that finishes forgets its steps with
// its progress, so it writes the request before delivery and nothing for
// the response; one that fails after the response keeps it.
func TestRemoteCommandRecordsTheResponseOnlyForAReactionThatDoesNotFinish(t *testing.T) {
	t.Parallel()
	log := &sqlLog{}
	source, destination := newFixtureWith(t, own, log.option()), newFixture(t)
	destination.migrate(t)
	var calls, fails atomic.Int32
	remote := testv1.NewAccountServiceDepositRemote(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		calls.Add(1)
		return testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
	})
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
	const steps = "INSERT INTO urdr_steps"
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	// A reaction run again would call once more, and write no more for it.
	if got, events := log.with(steps), countEvents(t, destination.db); got != 1 || events != 1 {
		t.Fatalf("a send in a reaction that finished wrote %d steps for %d events of the destination, want the request alone and one event", got, events)
	}
	calls.Store(1)
	if _, err := source.deposit.Execute(t.Context(), depositReq("2", 20)); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, source.app)
	if got := log.with(steps) - 1; got != 2 || calls.Load() != 2 || fails.Load() != 2 {
		t.Fatalf("a send in a reaction that failed after it wrote %d steps in %d calls and %d runs, want the request and the response, one call and two runs",
			got, calls.Load()-1, fails.Load())
	}
	var left int
	if err := source.db.QueryRow(t.Context(), `SELECT COUNT(*) FROM urdr_steps`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("steps left = %d, %v; want none once the reactions finished", left, err)
	}
}

// A reaction that runs again with its request recorded and no response (a
// process that stopped before the reactor's progress was recorded) sends
// the recorded request again under its command id, and the destination
// answers from its record with the response it gave.
func TestRemoteCommandSentAgainGetsTheResponseTheDestinationRecorded(t *testing.T) {
	t.Parallel()
	source, destination := newFixture(t), newFixture(t)
	destination.migrate(t)
	var mu sync.Mutex
	var requests []*testv1.DepositRequest
	var responses []*testv1.DepositResponse
	remote := testv1.NewAccountServiceDepositRemote(func(ctx context.Context, req *testv1.DepositRequest) (*testv1.DepositResponse, error) {
		res, err := testv1.RespondAccountServiceDeposit(destination.deposit)(ctx, req)
		if err == nil {
			mu.Lock()
			requests, responses = append(requests, req), append(responses, res)
			mu.Unlock()
		}
		return res, err
	})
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
	source.migrate(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { source.app.Run(ctx); close(done) }()
	if _, err := source.deposit.Execute(t.Context(), depositReq("1", 10)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-delivered:
	case <-t.Context().Done():
		t.Fatal("delivery did not complete")
	}
	cancel()
	<-done
	// The reaction that was stopped recorded its response; a process that
	// stops with no time for that leaves the request alone.
	tag, err := source.db.Exec(t.Context(), `DELETE FROM urdr_steps WHERE step_name LIKE '%/response'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("deleting the response recorded = %v, %v; want the one of the reaction that was stopped", tag, err)
	}
	var left int
	if err := source.db.QueryRow(t.Context(), `SELECT COUNT(*) FROM urdr_steps`).Scan(&left); err != nil || left != 1 {
		t.Fatalf("steps left = %d, %v; want the request", left, err)
	}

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
	if len(requests) < 2 || countEvents(t, destination.db) != 1 {
		t.Fatalf("calls = %d and the destination's events = %d, want the request sent again and one event", len(requests), countEvents(t, destination.db))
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
