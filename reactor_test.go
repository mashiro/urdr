package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// eventually fails the test unless cond holds within ten seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// balance reads an account's balance through a command that decides nothing.
func balance(t *testing.T, f *fixture, id string) int64 {
	t.Helper()
	res, err := f.peek.Execute(context.Background(), connect.NewRequest(testv1.PeekRequest_builder{AccountId: id}.Build()))
	if err != nil {
		t.Fatal(err)
	}
	return res.State.Balance
}

// passed reports whether the reactor or projection has passed the position.
func passed(t *testing.T, db *sql.DB, name string, position uint64) bool {
	t.Helper()
	var p uint64
	err := db.QueryRow(`SELECT position FROM urdr_projections WHERE name = $1`, name).Scan(&p)
	if errors.Is(err, sql.ErrNoRows) {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return p >= position
}

func TestReactorSendsACommandOncePerEventAcrossRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	bonus := urdr.NewReactor(f.app, "bonus")
	var calls atomic.Int32
	urdr.React(bonus, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if _, err := f.deposit.Send(ctx, r, depositReq(r.ID, 100)); err != nil {
				return err
			}
			if calls.Add(1) == 1 {
				return errors.New("crashed after sending")
			}
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	res, err := f.open.Handle(ctx, connect.NewRequest(openReq("1", "a@example.com")))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the opening", func() bool { return passed(t, f.db, "bonus", res.Msg.GetPosition()) })
	if got := calls.Load(); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
	if got := balance(t, f, "1"); got != 100 {
		t.Errorf("balance = %d, want one bonus of 100", got)
	}
	if bonus.Err() != nil {
		t.Errorf("Err() = %v after the retry succeeded", bonus.Err())
	}
}

func TestReactorReportsTheErrorItRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	stuck := urdr.NewReactor(f.app, "stuck")
	urdr.React(stuck, f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		return errors.New("mail server down")
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 1))); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor reports its error", func() bool { return stuck.Err() != nil })
}

func TestReactorSkipsAnEventItGivesUpOn(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	skipper := urdr.NewReactor(f.app, "skipper")
	var seen atomic.Int64
	urdr.React(skipper, f.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.Event.GetDeposited().GetAmount() == 13 {
			return urdr.Skip(errors.New("unlucky"))
		}
		seen.Add(r.Event.GetDeposited().GetAmount())
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	var last *connect.Response[urdrv1.CommandResult]
	for _, amount := range []int64{1, 13, 2} {
		res, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", amount)))
		if err != nil {
			t.Fatal(err)
		}
		last = res
	}
	eventually(t, "the reactor passes the last event", func() bool { return passed(t, f.db, "skipper", last.Msg.GetPosition()) })
	if got := seen.Load(); got != 3 {
		t.Errorf("seen = %d, want 1 + 2", got)
	}
	var reason string
	if err := f.db.QueryRow(`SELECT error FROM urdr_skipped WHERE name = 'skipper'`).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "unlucky" {
		t.Errorf("skipped because %q, want unlucky", reason)
	}
}

func TestScheduledCommandRunsWhenDue(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	const delay = 300 * time.Millisecond
	timer := urdr.NewReactor(f.app, "welcome")
	var calls atomic.Int32
	urdr.React(timer, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			if err := f.deposit.Schedule(ctx, r, r.RecordedAt.Add(delay), depositReq(r.ID, 1)); err != nil {
				return err
			}
			// The schedule rolls back with the failed reaction.
			if calls.Add(1) == 1 {
				return errors.New("crashed after scheduling")
			}
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	opened := time.Now()
	if _, err := f.open.Handle(ctx, connect.NewRequest(openReq("1", "a@example.com"))); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the deposit is made", func() bool { return balance(t, f, "1") > 0 })
	if elapsed := time.Since(opened); elapsed < delay-50*time.Millisecond {
		t.Errorf("the deposit came after %v, before it was due", elapsed)
	}
	eventually(t, "the schedule is cleared", func() bool {
		var n int
		if err := f.db.QueryRow(`SELECT count(*) FROM urdr_schedule`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 0
	})
	if got := balance(t, f, "1"); got != 1 {
		t.Errorf("balance = %d, want 1", got)
	}
}

func TestSchedulingACommandBoundTwiceIsRefused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	again := urdr.NewCommand(f.accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	timer := urdr.NewReactor(f.app, "timer")
	errs := make(chan error, 1)
	urdr.React(timer, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		select {
		case errs <- again.Schedule(ctx, r, time.Now(), depositReq(r.ID, 1)):
		default:
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Handle(ctx, connect.NewRequest(depositReq("1", 1))); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errs:
		if err == nil {
			t.Error("scheduling an ambiguous command succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the reactor did not run")
	}
}
