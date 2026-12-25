package urdr_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func TestAuthorizationRunsBeforeEveryReplay(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	calls := 0
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) *connect.Error {
			calls++
			if urdr.ActorFrom(ctx) != "owner" {
				return connect.NewError(connect.CodePermissionDenied, "not the owner")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := withID(openReq("1", "owner@example.com"), "open")
	_, err := open.Execute(t.Context(), req)
	wantCode(t, err, connect.CodePermissionDenied)
	owner := urdr.WithActor(t.Context(), "owner")
	first, err := open.Execute(owner, req)
	if err != nil {
		t.Fatal(err)
	}
	_, err = open.Execute(t.Context(), req)
	wantCode(t, err, connect.CodePermissionDenied)
	again, err := open.Execute(owner, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.Token != again.Token || first.Version != again.Version || calls != 4 {
		t.Fatalf("first=%+v again=%+v authorization calls=%d", first, again, calls)
	}
}

func TestAuthorizationFailureIsNotRecorded(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	failed := true
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId, (*testv1.OpenRequest).SetCommandId), urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithAuthorization(func(context.Context, *testv1.OpenRequest) *connect.Error {
			if failed {
				return connect.NewError(connect.CodeUnavailable, "the policy service is down")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := withID(openReq("1", "owner@example.com"), "open")
	_, err := open.Execute(t.Context(), req)
	wantCode(t, err, connect.CodeUnavailable)
	failed = false
	if _, err := open.Execute(t.Context(), req); err != nil {
		t.Fatal(err)
	}
}

func TestScheduledExecutionChecksAuthorization(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	st := another()
	app := urdr.New(st)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	var calls atomic.Int32
	var revoked atomic.Bool
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount, urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) *connect.Error {
			calls.Add(1)
			if urdr.ActorFrom(ctx) != "scheduler" {
				t.Error("scheduled authorization lost the actor")
			}
			if revoked.Load() {
				return connect.NewError(connect.CodePermissionDenied, "access revoked")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, due := urdr.WithActor(t.Context(), "scheduler"), time.Now()
	denied, err := scheduleNew(ctx, open, "denied", due, openReq("1", "owner@example.com"))
	if err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if calls.Load() != 2 {
		t.Fatalf("authorization calls = %d", calls.Load())
	}
	events, err := accounts.History(t.Context(), "1", 0, 0)
	if err != nil || len(events.Events) != 0 {
		t.Fatalf("unauthorized scheduled events: %v, %v", events.Events, err)
	}
	// Every call about the reservation is checked, also a lookup.
	_, err = open.Reserved(ctx, denied, openReq("1", "owner@example.com"))
	wantCode(t, err, connect.CodePermissionDenied)
	_, err = open.Unschedule(ctx, denied, openReq("1", "owner@example.com"))
	wantCode(t, err, connect.CodePermissionDenied)
	// The denial was recorded, so the reservation has fired and does not run
	// again, even though the actor is allowed again.
	revoked.Store(false)
	status, err := open.ScheduleAt(ctx, denied, 0, due, openReq("1", "owner@example.com"))
	wantStatus(t, "the same call after the denial", status, err, urdr.ReservationFired, 1, 2)
	urdrtest.Settle(t, app)
	if calls.Load() != 5 {
		t.Fatalf("authorization calls = %d, want 5", calls.Load())
	}
	events, err = accounts.History(t.Context(), "1", 0, 0)
	if err != nil || len(events.Events) != 0 {
		t.Fatalf("a denied id ran again: %v, %v", events.Events, err)
	}
}

func TestScheduleAtChecksAuthorization(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	st := another()
	app := urdr.New(st)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount, urdr.WithTargetRules[*testv1.OpenRequest]("test"),
		urdr.WithAuthorization(func(context.Context, *testv1.OpenRequest) *connect.Error {
			return connect.NewError(connect.CodePermissionDenied, "not allowed")
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err := scheduleNew(t.Context(), open, "denied", time.Now(), openReq("1", "owner@example.com"))
	wantCode(t, err, connect.CodePermissionDenied)
	due, err := cellstate.Schedules(t.Context(), st, store.ScheduleFilter{})
	if err != nil || len(due) != 0 {
		t.Fatalf("scheduled despite the denial: %v, %v", due, err)
	}
}

// A reaction retried after a denied Send gets the same denial, even when
// the policy has changed since, as it would a rejection by the decision.
func TestARetriedReactionGetsTheFirstAuthorizationDenial(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount)
	var checks atomic.Int32
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
		urdr.WithAuthorization(func(context.Context, *testv1.DepositRequest) *connect.Error {
			if checks.Add(1) == 1 {
				return connect.NewError(connect.CodePermissionDenied, "not yet")
			}
			return nil
		}))
	var attempts, rejections atomic.Int32
	reacting.OnEvery(urdr.NewAction(app, "bonus"), accounts, "bonus", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		if re.Event.WhichEvent() != testv1.AccountEvent_Opened_case {
			return nil
		}
		_, rejected, err := deposit.Send(ctx, re.A, "deposit", depositReq(re.ID, 100))
		if err != nil {
			return err
		}
		if rejected != nil {
			rejections.Add(1)
		}
		if attempts.Add(1) == 1 {
			return connect.NewError(connect.CodeUnavailable, "a later step failed")
		}
		return nil
	})
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	if _, err := open.Execute(t.Context(), openReq("1", "owner@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, app)
	// The retried send is checked again and allowed; the id's claim finds
	// the first denial.
	if attempts.Load() != 2 || rejections.Load() != 2 || checks.Load() != 2 {
		t.Fatalf("attempts=%d rejections=%d checks=%d", attempts.Load(), rejections.Load(), checks.Load())
	}
	events, err := accounts.History(t.Context(), "1", 0, 0)
	if err != nil || len(events.Events) != 1 {
		t.Fatalf("events = %v, %v; want only the opening", events.Events, err)
	}
}

// signedIn is an application's own option: a generic function, passed by
// name, takes its command type from the command it configures.
func signedIn[C proto.Message](o *urdr.CommandOptions[C]) {
	urdr.WithAuthorization(func(ctx context.Context, _ C) *connect.Error {
		if urdr.ActorFrom(ctx) == "" {
			return connect.NewError(connect.CodeUnauthenticated, "sign in first")
		}
		return nil
	})(o)
}

type tellers struct{ names []string }

// only is an option that needs state: a generic method, passed as t.only.
func (t tellers) only[C proto.Message](o *urdr.CommandOptions[C]) {
	urdr.WithAuthorization(func(ctx context.Context, _ C) *connect.Error {
		if !slices.Contains(t.names, urdr.ActorFrom(ctx)) {
			return connect.NewError(connect.CodePermissionDenied, "tellers only")
		}
		return nil
	})(o)
}

func TestAnOptionOfTheApplicationNeedsNoTypeArgument(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	staff := tellers{names: []string{"teller"}}
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount, signedIn)
	deposit := testv1.NewAccountServiceDepositCommand(accounts, Account.Deposit, staff.only)
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := open.Execute(t.Context(), openReq("1", "a@example.com")); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("anonymous open = %v, want Unauthenticated", err)
	}
	customer := urdr.WithActor(t.Context(), "a@example.com")
	if _, err := open.Execute(customer, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	if _, err := deposit.Execute(customer, depositReq("1", 5)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("customer's deposit = %v, want PermissionDenied", err)
	}
	if _, err := deposit.Execute(urdr.WithActor(t.Context(), "teller"), depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
}
