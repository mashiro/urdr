package urdr_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
)

// partitioned sizes a test's pool for Run with multiple shard worker groups,
// and for two processes on it.
var partitioned = []poolOption{maxConns(16)}

func TestAPartitionedReactorIsHeldUpOnlyInTheFailingPartition(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mail := urdr.NewAction(f.app, "mail", urdr.WithWorkers(4))
	var mu sync.Mutex
	seen := map[string][]int64{}
	reacting.OnEvery(mail, f.accounts, "mail", func(_ context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.ID == "stuck" {
			return errors.New("this one's mail server is down")
		}
		mu.Lock()
		defer mu.Unlock()
		seen[r.ID] = append(seen[r.ID], r.Event.GetDeposited().GetAmount())
		return nil
	})
	f.migrate(t)
	run(t, f.app)

	if _, err := f.deposit.Execute(ctx, depositReq("stuck", 1)); err != nil {
		t.Fatal(err)
	}
	const accounts = 20
	for i := range accounts {
		for _, amount := range []int64{1, 2, 3} {
			if _, err := f.deposit.Execute(ctx, depositReq(strconv.Itoa(i), amount)); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Accounts on other shards are reacted to, each in order, while the stuck
	// shard retries.
	eventually(t, "the other shards react", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) > accounts/2
	})
	eventually(t, "the stuck shard fails", func() bool { return mail.Err() != nil })
	mu.Lock()
	for id, amounts := range seen {
		if len(amounts) == 3 && (amounts[0] != 1 || amounts[1] != 2 || amounts[2] != 3) {
			t.Errorf("account %s was reacted to in the order %v", id, amounts)
		}
	}
	mu.Unlock()
	s, err := ops.ReadStatus(ctx, f.app)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Groups) != 1 || s.Groups[0].Name != "mail" || s.Groups[0].Err == nil {
		t.Errorf("groups = %+v, want mail retrying", s.Groups)
	}
}

func TestRepartitioningGoesOnFromWhereTheReactorWas(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	var mu sync.Mutex
	count := 0
	react := func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		count++
		return nil
	}
	reacting.OnEvery(urdr.NewAction(f.app, "mail", urdr.WithWorkers(1)), f.accounts, "mail", react)
	f.migrate(t)
	stop := runContext(ctx, t, f.app)
	last := deposits(t, f, 1, 2, 3)
	eventually(t, "the group passes the deposits", func() bool { return passed(t, f.cell, "mail", last.Token) })
	stop()

	// The same group with 3 worker groups, in a new process.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	reacting.OnEvery(urdr.NewAction(app, "mail", urdr.WithWorkers(3)), accounts, "mail", react)
	run(t, app)
	res, err := deposit.Execute(ctx, depositReq("1", 4))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the new deposit", func() bool {
		return passed(t, f.cell, "mail", res.Token)
	})
	mu.Lock()
	defer mu.Unlock()
	if count != 4 {
		t.Errorf("reactions = %d, want 4: the old ones not repeated", count)
	}
}

// Changing worker counts back and forth goes on from where the group is,
// never reacting to already-passed events again.
func TestRepartitioningBackDoesNotReactAgain(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mu sync.Mutex
	count := 0
	process := func(n int, amount int64) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
		mail := urdr.NewAction(app, "mail", urdr.WithWorkers(n))
		reacting.OnEvery(mail, accounts, "mail", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
			mu.Lock()
			defer mu.Unlock()
			count++
			return nil
		})
		stop := runContext(ctx, t, app)
		defer stop()
		res, err := deposit.Execute(ctx, depositReq(strconv.Itoa(int(amount)), amount))
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, "the group passes the deposit", func() bool {
			return passed(t, f.cell, "mail", res.Token)
		})
	}
	process(1, 1)
	process(3, 2)
	process(1, 3)
	process(3, 4)
	mu.Lock()
	defer mu.Unlock()
	if count != 4 {
		t.Errorf("reactions = %d, want 4: none repeated", count)
	}
}

// While a process with an older worker count still runs (a rolling deploy),
// starting another process with a different worker count shares shard cursors
// and leaves neither repeating past events.
func TestRepartitioningLeavesARunningOldProcessWhereItWas(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	start := func(n int) (*atomic.Int64, *urdr.Command[Account, *testv1.DepositRequest]) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
		var count atomic.Int64
		reacting.OnEvery(urdr.NewAction(app, "mail", urdr.WithWorkers(n)), accounts, "mail", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
			count.Add(1)
			return nil
		})
		run(t, app)
		return &count, deposit
	}
	old, deposit := start(1)
	for _, amount := range []int64{1, 2} {
		if _, err := deposit.Execute(ctx, depositReq("1", amount)); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the old process reacts to both deposits", func() bool { return old.Load() == 2 })

	added, _ := start(3)
	res, err := deposit.Execute(ctx, depositReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the group passes the new deposit", func() bool { return passed(t, f.cell, "mail", res.Token) })
	if got := old.Load() + added.Load(); got < 3 {
		t.Errorf("total reactions = %d, want at least 3", got)
	}
	if got := old.Load(); got > 3 {
		t.Errorf("the old process reacted %d times, want at most 3", got)
	}
}
