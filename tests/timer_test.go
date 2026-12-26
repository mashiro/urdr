package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/store"
)

// timers returns the timers of handlers that wait for their time, by
// owner/command/id.
func timers(t *testing.T, s urdr.Cell) map[string]store.Scheduled {
	t.Helper()
	out := map[string]store.Scheduled{}
	for _, sc := range schedules(t, s) {
		if sc.Timer.Kind != store.TimerDirect && !sc.Firing {
			out[sc.Timer.Owner+"/"+sc.Timer.Command+"/"+sc.Timer.ID] = sc
		}
	}
	return out
}

// firings returns the commands whose firing is committed.
func firings(t *testing.T, s urdr.Cell) []store.Scheduled {
	t.Helper()
	return slices.DeleteFunc(schedules(t, s), func(sc store.Scheduled) bool { return !sc.Firing })
}

func schedules(t *testing.T, s urdr.Cell) []store.Scheduled {
	t.Helper()
	all, err := cellstate.Schedules(context.Background(), s, store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// amount decodes the deposit a timer sends.
func amount(t *testing.T, sc store.Scheduled) int64 {
	t.Helper()
	var d testv1.DepositRequest
	if err := proto.Unmarshal(sc.Data, &d); err != nil {
		t.Fatal(err)
	}
	return d.GetAmount()
}

// reminder sets a timer named after the account on a deposit, to deposit
// the amount again in an hour, and cancels it on a withdrawal.
func reminder(f *fixture, r *urdr.Action, id string) {
	reacting.OnEvery(r, f.accounts, id, func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		switch re.Event.WhichEvent() {
		case testv1.AccountEvent_Deposited_case:
			return f.deposit.Schedule(ctx, re.A, "remind/"+re.ID, time.Now().Add(time.Hour), depositReq(re.ID, re.Event.GetDeposited().GetAmount()))
		case testv1.AccountEvent_Withdrawn_case:
			return f.deposit.Cancel(ctx, re.A, "remind/"+re.ID)
		case testv1.AccountEvent_Opened_case, testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
}

const remindA = "reminder/urdrtest.v1.DepositRequest/remind/a"

func TestATimerIsReplacedAndCanceledByItsID(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	r := urdr.NewAction(f.app, "reminder")
	reminder(f, r, "reminder")
	f.migrate(t)
	run(t, f.app)
	st := f.another()

	depositsToA(t, f, 5)
	eventually(t, "the timer is set", func() bool { return len(timers(t, st)) == 1 })
	set := timers(t, st)[remindA]
	if amount(t, set) != 5 {
		t.Fatalf("timers = %+v, want %s depositing 5", timers(t, st), remindA)
	}
	second := depositsToA(t, f, 7)
	eventually(t, "the group passes the second deposit", func() bool { return passed(t, f.cell, "reminder", second.Token) })
	got := timers(t, st)
	if len(got) != 1 || amount(t, got[remindA]) != 7 || got[remindA].Key == set.Key {
		t.Fatalf("timers = %+v, want %s replaced by one depositing 7 under another command id", got, remindA)
	}
	if got[remindA].Origin.CausedBy != endOf(t, second.Token) {
		t.Errorf("caused by %s, want the second deposit %s", got[remindA].Origin.CausedBy, endOf(t, second.Token))
	}
	res, err := f.withdraw.Execute(ctx, withdrawReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the withdrawal", func() bool { return passed(t, f.cell, "reminder", res.Token) })
	if got := timers(t, st); len(got) != 0 {
		t.Errorf("timers = %+v, want the timer canceled", got)
	}
	// Canceling a timer that is not set is not an error: the group goes
	// on.
	res, err = f.withdraw.Execute(ctx, withdrawReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the second withdrawal", func() bool { return passed(t, f.cell, "reminder", res.Token) })
	if err := r.Err(); err != nil {
		t.Errorf("Err() = %v, want nil", err)
	}
}

// depositsToA deposits the amounts into account a, returning the last
// result.
func depositsToA(t *testing.T, f *fixture, amounts ...int64) urdr.Result[Account] {
	t.Helper()
	var res urdr.Result[Account]
	for _, a := range amounts {
		var err error
		if res, err = f.deposit.Execute(context.Background(), depositReq("a", a)); err != nil {
			t.Fatal(err)
		}
	}
	return res
}

func TestTheLastTimerChangeInAReactionWins(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	r := urdr.NewAction(f.app, "changes")
	urdr.On(r, f.accounts, (*testv1.AccountEvent).GetDeposited, "changes", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Deposited) error {
		later := time.Now().Add(time.Hour)
		return errors.Join(
			// Set, then canceled.
			f.deposit.Schedule(ctx, re, "canceled", later, depositReq(re.ID, 1)),
			f.deposit.Cancel(ctx, re, "canceled"),
			// Canceled, then set.
			f.deposit.Cancel(ctx, re, "set"),
			f.deposit.Schedule(ctx, re, "set", later, depositReq(re.ID, 2)),
			// Set twice.
			f.deposit.Schedule(ctx, re, "twice", later, depositReq(re.ID, 3)),
			f.deposit.Schedule(ctx, re, "twice", later, depositReq(re.ID, 4)),
		)
	})
	f.migrate(t)
	run(t, f.app)

	res := depositsToA(t, f, 1)
	eventually(t, "the group passes the deposit", func() bool { return passed(t, f.cell, "changes", res.Token) })
	got := timers(t, f.another())
	const prefix = "changes/urdrtest.v1.DepositRequest/"
	if len(got) != 2 || amount(t, got[prefix+"set"]) != 2 || amount(t, got[prefix+"twice"]) != 4 {
		t.Errorf("timers = %+v, want set depositing 2 and twice depositing 4", got)
	}
}

func TestTimersAreTheReactorsOwnAndTheirCommands(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	reminder(f, urdr.NewAction(f.app, "reminder"), "reminder")
	// Another group sets a timer with the same id, and one with the
	// same id for another command, and keeps both when reminder cancels
	// its own.
	other := urdr.NewAction(f.app, "other")
	urdr.On(other, f.accounts, (*testv1.AccountEvent).GetDeposited, "other", func(ctx context.Context, re urdr.ActionContext, _ *testv1.Deposited) error {
		later := time.Now().Add(time.Hour)
		return errors.Join(
			f.deposit.Schedule(ctx, re, "remind/"+re.ID, later, depositReq(re.ID, 1)),
			f.withdraw.Schedule(ctx, re, "remind/"+re.ID, later, withdrawReq(re.ID, 1)),
		)
	})
	f.migrate(t)
	run(t, f.app)

	depositsToA(t, f, 5)
	res, err := f.withdraw.Execute(context.Background(), withdrawReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "both groups pass the withdrawal", func() bool {
		return passed(t, f.cell, "reminder", res.Token) && passed(t, f.cell, "other", res.Token)
	})
	got := timers(t, f.another())
	_, deposit := got["other/urdrtest.v1.DepositRequest/remind/a"]
	_, withdraw := got["other/urdrtest.v1.WithdrawRequest/remind/a"]
	if len(got) != 2 || !deposit || !withdraw {
		t.Errorf("timers = %+v, want only the other group's two", got)
	}
}

// A group's timers are named by the group, not its partitions: one set
// before the group is partitioned is replaced and canceled after.
func TestATimerKeepsItsIDAcrossPartitions(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	reminder(f, urdr.NewAction(f.app, "reminder"), "reminder")
	f.migrate(t)
	stop := runContext(ctx, t, f.app)
	res := depositsToA(t, f, 5)
	eventually(t, "the group passes the deposit", func() bool { return passed(t, f.cell, "reminder", res.Token) })
	stop()

	g := anotherProcess(f)
	reminder(g, urdr.NewAction(g.app, "reminder", urdr.WithWorkers(3)), "reminder")
	run(t, g.app)
	st := f.another()
	depositsToA(t, g, 7)
	eventually(t, "the timer is replaced", func() bool {
		got := timers(t, st)
		return len(got) == 1 && amount(t, got[remindA]) == 7
	})
	if _, err := g.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the timer is canceled", func() bool { return len(timers(t, st)) == 0 })
}

// anotherProcess is the fixture's app and commands in a new process on the
// same database.
func anotherProcess(f *fixture) *fixture {
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	return &fixture{
		another:  f.another,
		db:       f.db,
		app:      app,
		accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test")),
		withdraw: urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
			urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId), urdr.WithTargetRules[*testv1.WithdrawRequest]("test")),
	}
}

func TestATimerIsSetAgainByALaterEvent(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	bonus := urdr.NewAction(f.app, "bonus")
	urdr.On(bonus, f.accounts, (*testv1.AccountEvent).GetDeposited, "bonus/deposited", func(ctx context.Context, re urdr.ActionContext, d *testv1.Deposited) error {
		switch d.GetAmount() {
		case 10:
			return f.deposit.Schedule(ctx, re, "bonus/"+re.ID, time.Now(), depositReq(re.ID, 1))
		case 20:
			return f.deposit.Schedule(ctx, re, "bonus/"+re.ID, time.Now().Add(time.Hour), depositReq(re.ID, 2))
		case 30:
			return f.deposit.Cancel(ctx, re, "bonus/"+re.ID)
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	st := f.another()

	// Sent, then set again and sent again.
	depositsToA(t, f, 10)
	eventually(t, "the bonus is sent", func() bool { return f.balance(t, "a") == 11 })
	depositsToA(t, f, 10)
	eventually(t, "the bonus is sent again", func() bool { return f.balance(t, "a") == 22 })
	// Canceled, then set again.
	res := depositsToA(t, f, 20, 30)
	eventually(t, "the bonus is canceled", func() bool { return passed(t, f.cell, "bonus", res.Token) })
	if got := timers(t, st); len(got) != 0 {
		t.Errorf("timers = %+v, want the bonus canceled", got)
	}
	depositsToA(t, f, 10)
	eventually(t, "the bonus is set and sent again", func() bool { return f.balance(t, "a") == 83 })
	eventually(t, "nothing is left scheduled", func() bool { return scheduled(t, f) == 0 })
}

func TestATimerNeedsAnID(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	errs := make(chan error, 2)
	r := urdr.NewAction(f.app, "timers")
	reacting.OnEvery(r, f.accounts, "timers", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
		errs <- f.deposit.Schedule(ctx, re.A, "", time.Now(), depositReq(re.ID, 1))
		errs <- f.deposit.Cancel(ctx, re.A, "")
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	depositsToA(t, f, 1)
	for range 2 {
		wantCode(t, <-errs, connect.CodeInvalidArgument)
	}
}

func TestAdminServiceListsTheTimersOfAnAction(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	reminder(f, urdr.NewAction(f.app, "reminder"), "reminder")
	// A name with what timer names escape, which begins as the other's.
	reminder(f, urdr.NewAction(f.app, "reminder/x%"), "reminder/x%")
	f.migrate(t)
	run(t, f.app)
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)
	if _, err := scheduleNew(ctx, f.deposit, "bonus-1", time.Now().Add(time.Hour), depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	depositsToA(t, f, 5)
	eventually(t, "the timers are set", func() bool { return scheduled(t, f) == 3 })

	list := func(id string) []string {
		t.Helper()
		res, err := client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{ProcessingId: id}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, c := range res.GetCommands() {
			out = append(out, c.GetProcessingId()+" "+c.GetTimerId())
		}
		slices.Sort(out)
		return out
	}
	for _, tc := range []struct {
		id   string
		want []string
	}{
		{"", []string{" bonus-1", "reminder remind/a", "reminder/x% remind/a"}},
		{"reminder", []string{"reminder remind/a"}},
		{"reminder/x%", []string{"reminder/x% remind/a"}},
		{"remind", nil},
	} {
		if got := list(tc.id); !slices.Equal(got, tc.want) {
			t.Errorf("%q: timers %q, want %q", tc.id, got, tc.want)
		}
	}
}
