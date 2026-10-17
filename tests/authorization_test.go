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
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func TestAuthorizationRunsBeforeEveryReplay(t *testing.T) {
	t.Parallel()
	_, another := testStore(t)
	app := urdr.New(another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	calls := 0
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId),
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) error {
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
	if first.Position != again.Position || first.Version != again.Version || calls != 4 {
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
		urdr.WithCommandID((*testv1.OpenRequest).GetCommandId),
		urdr.WithAuthorization(func(context.Context, *testv1.OpenRequest) error {
			if failed {
				return errors.New("private policy service failure")
			}
			return nil
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	req := withID(openReq("1", "owner@example.com"), "open")
	_, err := open.Execute(t.Context(), req)
	wantCode(t, err, connect.CodeUnavailable)
	if strings.Contains(err.Error(), "private policy service failure") {
		t.Fatal("private error exposed")
	}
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
	open := urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount,
		urdr.WithAuthorization(func(ctx context.Context, _ *testv1.OpenRequest) error {
			calls.Add(1)
			if urdr.ActorFrom(ctx) != "revoked" {
				t.Error("scheduled authorization lost the actor")
			}
			return connect.NewError(connect.CodePermissionDenied, "access revoked")
		}))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := open.ScheduleAt(urdr.WithActor(t.Context(), "revoked"), "denied", time.Now(), openReq("1", "owner@example.com")); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	urdrtest.Settle(t, app)
	if calls.Load() != 1 {
		t.Fatalf("authorization calls = %d", calls.Load())
	}
	events, err := accounts.History(t.Context(), "1", 0, 0)
	if err != nil || len(events) != 0 {
		t.Fatalf("unauthorized scheduled events: %v, %v", events, err)
	}
	if _, ok, err := st.Outcome(t.Context(), "app/denied", 0); err != nil || ok {
		t.Fatalf("denial recorded: %v, %v", ok, err)
	}
}
