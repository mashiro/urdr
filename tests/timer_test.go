package urdr_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
)

// timers returns the commands scheduled under reactors' timers, by timer.
func timers(t *testing.T, s store.Store) map[string]store.Scheduled {
	t.Helper()
	all, err := s.Schedules(context.Background(), store.ScheduleFilter{})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Scheduled{}
	for _, sc := range all {
		if sc.Timer != "" {
			out[sc.Timer] = sc
		}
	}
	return out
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
func reminder(f *fixture, r *urdr.Reactor) {
	urdr.React(r, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		switch re.Event.WhichEvent() {
		case testv1.AccountEvent_Deposited_case:
			return f.deposit.Schedule(ctx, re, "remind/"+re.ID, time.Now().Add(time.Hour), depositReq(re.ID, re.Event.GetDeposited().GetAmount()))
		case testv1.AccountEvent_Withdrawn_case:
			return f.deposit.Cancel(ctx, re, "remind/"+re.ID)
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
	r := urdr.NewReactor(f.app, "reminder")
	reminder(f, r)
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
	eventually(t, "the reactor passes the second deposit", func() bool { return passed(t, f.db, "reminder", second.Token) })
	got := timers(t, st)
	if len(got) != 1 || amount(t, got[remindA]) != 7 || got[remindA].Key == set.Key {
		t.Fatalf("timers = %+v, want %s replaced by one depositing 7 under another command id", got, remindA)
	}
	if got[remindA].Origin.CausedBy != second.Token {
		t.Errorf("caused by %s, want the second deposit %s", got[remindA].Origin.CausedBy, second.Token)
	}
	res, err := f.withdraw.Execute(ctx, withdrawReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the withdrawal", func() bool { return passed(t, f.db, "reminder", res.Token) })
	if got := timers(t, st); len(got) != 0 {
		t.Errorf("timers = %+v, want the timer canceled", got)
	}
	// Canceling a timer that is not set is not an error: the reactor goes
	// on.
	res, err = f.withdraw.Execute(ctx, withdrawReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the reactor passes the second withdrawal", func() bool { return passed(t, f.db, "reminder", res.Token) })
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
	r := urdr.NewReactor(f.app, "changes")
	urdr.ReactTo(r, f.accounts, (*testv1.AccountEvent).GetDeposited, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], _ *testv1.Deposited) error {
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
	eventually(t, "the reactor passes the deposit", func() bool { return passed(t, f.db, "changes", res.Token) })
	got := timers(t, f.another())
	const prefix = "changes/urdrtest.v1.DepositRequest/"
	if len(got) != 2 || amount(t, got[prefix+"set"]) != 2 || amount(t, got[prefix+"twice"]) != 4 {
		t.Errorf("timers = %+v, want set depositing 2 and twice depositing 4", got)
	}
}

func TestTimersAreTheReactorsOwnAndTheirCommands(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	reminder(f, urdr.NewReactor(f.app, "reminder"))
	// Another reactor sets a timer with the same id, and one with the
	// same id for another command, and keeps both when reminder cancels
	// its own.
	other := urdr.NewReactor(f.app, "other")
	urdr.ReactTo(other, f.accounts, (*testv1.AccountEvent).GetDeposited, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], _ *testv1.Deposited) error {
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
	eventually(t, "both reactors pass the withdrawal", func() bool {
		return passed(t, f.db, "reminder", res.Token) && passed(t, f.db, "other", res.Token)
	})
	got := timers(t, f.another())
	_, deposit := got["other/urdrtest.v1.DepositRequest/remind/a"]
	_, withdraw := got["other/urdrtest.v1.WithdrawRequest/remind/a"]
	if len(got) != 2 || !deposit || !withdraw {
		t.Errorf("timers = %+v, want only the other reactor's two", got)
	}
}

// A reactor's timers are named by the reactor, not its partitions: one set
// before the reactor is partitioned is replaced and canceled after.
func TestATimerKeepsItsIDAcrossPartitions(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	reminder(f, urdr.NewReactor(f.app, "reminder"))
	f.migrate(t)
	stop := runContext(ctx, t, f.app)
	res := depositsToA(t, f, 5)
	eventually(t, "the reactor passes the deposit", func() bool { return passed(t, f.db, "reminder", res.Token) })
	stop()

	g := anotherProcess(f)
	reminder(g, urdr.NewReactor(g.app, "reminder", urdr.WithWorkers(3)))
	run(t, g.app)
	st := f.another()
	second := depositsToA(t, g, 7)
	// This wait timed out once on CI with nothing logged: when it does,
	// tell whether the reactor reacted, and who holds its leases.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		ctx := context.Background()
		var leases string
		if err := f.db.QueryRow(ctx, `SELECT COALESCE(string_agg(name || ' by ' || owner || ' until ' || expires_at::text, '; '), 'none') FROM urdr_leases`).Scan(&leases); err != nil {
			leases = err.Error()
		}
		var positions string
		if err := f.db.QueryRow(ctx, `SELECT COALESCE(string_agg(s.shard::text || ': head ' || s.seq::text || ', reminder at ' || COALESCE(w.seq, 0)::text, '; '), 'none')
			FROM urdr_shards s LEFT JOIN urdr_followers w ON w.name = 'reminder' AND w.shard = s.shard WHERE s.seq > 0`).Scan(&positions); err != nil {
			positions = err.Error()
		}
		t.Logf("the second deposit is at %s; shards: %s; leases: %s; timers: %+v", second.Token, positions, leases, timers(t, st))
	})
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
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)),
		withdraw: urdr.NewCommand(accounts, (*testv1.WithdrawRequest).GetAccountId, Account.Withdraw,
			urdr.WithCommandID((*testv1.WithdrawRequest).GetCommandId, (*testv1.WithdrawRequest).SetCommandId)),
	}
}

// Reacting again to the event that set a timer, once the timer was
// canceled or sent its command, sets it no more: here by retrying the
// events, which the reaction skipped after setting the timers, and which
// it now reacts to by canceling another timer first.
func TestReactingAgainDoesNotSetATimerAgain(t *testing.T) {
	accountApps(t, testReactingAgainDoesNotSetATimerAgain)
}
func testReactingAgainDoesNotSetATimerAgain(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	var retrying atomic.Bool
	var reactions atomic.Int32
	r := urdr.NewReactor(f.app, "reminder")
	urdr.React(r, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if re.Event.GetDeposited().GetAmount() != 5 {
			if re.Event.WhichEvent() == testv1.AccountEvent_Withdrawn_case {
				return f.deposit.Cancel(ctx, re, "remind/"+re.ID)
			}
			return nil
		}
		if retrying.Load() {
			// Changed since: another timer is changed first.
			if err := f.deposit.Cancel(ctx, re, "other"); err != nil {
				return err
			}
		}
		id, at := "remind/"+re.ID, time.Now().Add(time.Hour)
		if re.ID == "ran" {
			id, at = "now", time.Now()
		}
		err := f.deposit.Schedule(ctx, re, id, at, depositReq(re.ID, 1))
		reactions.Add(1)
		if err != nil || retrying.Load() {
			return err
		}
		return urdr.Skip(errors.New("later"))
	})
	f.migrate(t)
	stop := runContext(ctx, t, f.app)
	canceled := depositsToA(t, f, 5)
	if _, err := f.withdraw.Execute(ctx, withdrawReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	sent, err := f.deposit.Execute(ctx, depositReq("ran", 5))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "one timer is canceled and the other sends its command", func() bool {
		return scheduled(t, f) == 0 && f.balance(t, "ran") == 6
	})
	// Stopped, so that a timer set again would stay to be seen.
	stop()

	retrying.Store(true)
	for _, tok := range []string{canceled.Token, sent.Token} {
		if err := r.Retry(ctx, tok); err != nil {
			t.Fatal(err)
		}
	}
	if n := reactions.Load(); n != 4 {
		t.Errorf("reactions = %d, want each event's twice", n)
	}
	if got := scheduled(t, f); got != 0 {
		t.Errorf("scheduled = %d, want neither timer set again", got)
	}
}

func TestATimerIsSetAgainByALaterEvent(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	bonus := urdr.NewReactor(f.app, "bonus")
	urdr.ReactTo(bonus, f.accounts, (*testv1.AccountEvent).GetDeposited, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent], d *testv1.Deposited) error {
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
	eventually(t, "the bonus is canceled", func() bool { return passed(t, f.db, "bonus", res.Token) })
	if got := timers(t, st); len(got) != 0 {
		t.Errorf("timers = %+v, want the bonus canceled", got)
	}
	depositsToA(t, f, 10)
	eventually(t, "the bonus is set and sent again", func() bool { return f.balance(t, "a") == 83 })
	eventually(t, "nothing is left scheduled", func() bool { return scheduled(t, f) == 0 })
}

func TestATimerNeedsAnID(t *testing.T) { accountApps(t, testATimerNeedsAnID) }

func testATimerNeedsAnID(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	f := newFixture(t)
	errs := make(chan error, 2)
	r := urdr.NewReactor(f.app, "unnamed")
	urdr.React(r, f.accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		errs <- f.deposit.Schedule(ctx, re, "", time.Now(), depositReq(re.ID, 1))
		errs <- f.deposit.Cancel(ctx, re, "")
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	depositsToA(t, f, 1)
	for range 2 {
		wantCode(t, <-errs, connect.CodeInvalidArgument)
	}
}

func TestAdminServiceListsAReactorsTimers(t *testing.T) {
	accountApps(t, testAdminServiceListsAReactorsTimers)
}

func testAdminServiceListsAReactorsTimers(t *testing.T, newFixture fixtureFactory) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	reminder(f, urdr.NewReactor(f.app, "reminder"))
	// A name with what timer names escape, which begins as the other's.
	reminder(f, urdr.NewReactor(f.app, "reminder/x%"))
	f.migrate(t)
	run(t, f.app)
	srv := httptest.NewServer(f.app.AdminHandler(urdr.AdminStreams(f.accounts)))
	t.Cleanup(srv.Close)
	client := adminClientAt(srv.URL)
	if err := f.deposit.ScheduleAt(ctx, "bonus-1", time.Now().Add(time.Hour), depositReq("a", 1)); err != nil {
		t.Fatal(err)
	}
	depositsToA(t, f, 5)
	eventually(t, "the timers are set", func() bool { return scheduled(t, f) == 3 })

	list := func(reactor string) []string {
		t.Helper()
		res, err := client.ListScheduledCommands(ctx, urdrv1.ListScheduledCommandsRequest_builder{Reactor: reactor}.Build())
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, c := range res.GetCommands() {
			out = append(out, c.GetReactor()+" "+c.GetTimerId())
		}
		slices.Sort(out)
		return out
	}
	for _, tc := range []struct {
		reactor string
		want    []string
	}{
		{"", []string{" ", "reminder remind/a", "reminder/x% remind/a"}},
		{"reminder", []string{"reminder remind/a"}},
		{"reminder/x%", []string{"reminder/x% remind/a"}},
		{"remind", nil},
	} {
		if got := list(tc.reactor); !slices.Equal(got, tc.want) {
			t.Errorf("reactor %q: timers %q, want %q", tc.reactor, got, tc.want)
		}
	}
}
