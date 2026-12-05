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
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// partitioned sizes a test's pool for Run with reactors in partitions,
// and for two processes on it: each partition takes two connections.
var partitioned = []postgrestest.Option{postgrestest.MaxConns(16)}

func TestAPartitionedReactorIsHeldUpOnlyInTheFailingPartition(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	mail := urdr.NewReactor(f.app, "mail", urdr.WithPartitions(4))
	var mu sync.Mutex
	seen := map[string][]int64{}
	urdr.React(mail, f.accounts, func(_ context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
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
	// Some accounts share the stuck one's partition and wait; the others
	// are reacted to, each in order.
	eventually(t, "the other partitions react", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(seen) > accounts/2
	})
	// The stuck partition may not have reached its event yet.
	eventually(t, "the stuck partition fails", func() bool { return mail.Err() != nil })
	mu.Lock()
	for id, amounts := range seen {
		if len(amounts) == 3 && (amounts[0] != 1 || amounts[1] != 2 || amounts[2] != 3) {
			t.Errorf("account %s was reacted to in the order %v", id, amounts)
		}
	}
	mu.Unlock()
	s, err := f.app.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stopped := 0
	for _, p := range s.Reactors {
		if p.Err != nil {
			stopped++
		}
	}
	if len(s.Reactors) != 4 || stopped != 1 || s.Reactors[0].Name != "mail#0/4" {
		t.Errorf("reactors = %+v, want 4 partitions, 1 retrying", s.Reactors)
	}
}

func TestRepartitioningGoesOnFromWhereTheReactorWas(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	var mu sync.Mutex
	count := 0
	react := func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		count++
		return nil
	}
	urdr.React(urdr.NewReactor(f.app, "mail"), f.accounts, react)
	f.migrate(t)
	first, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		f.app.Run(first)
		close(done)
	}()
	last := deposits(t, f, 1, 2, 3)
	eventually(t, "the reactor passes the deposits", func() bool { return passed(t, f.db, "mail", last.Position) })
	cancel()
	<-done

	// The same reactor in three partitions, in a new process.
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	urdr.React(urdr.NewReactor(app, "mail", urdr.WithPartitions(3)), accounts, react)
	run(t, app)
	res, err := deposit.Execute(ctx, depositReq("1", 4))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "every partition passes the new deposit", func() bool {
		for i := range 3 {
			if !passed(t, f.db, "mail#"+strconv.Itoa(i)+"/3", res.Position) {
				return false
			}
		}
		return true
	})
	mu.Lock()
	defer mu.Unlock()
	if count != 4 {
		t.Errorf("reactions = %d, want 4: the old ones not repeated", count)
	}
}

// Going back to a partitioning used before goes on from where the reactor
// is, not from where that partitioning was left.
func TestRepartitioningBackDoesNotReactAgain(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	var mu sync.Mutex
	count := 0
	// process runs the reactor in n partitions until it has passed a new
	// deposit.
	process := func(n int, amount int64) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
		var opts []urdr.ReactorOption
		if n > 1 {
			opts = append(opts, urdr.WithPartitions(n))
		}
		mail := urdr.NewReactor(app, "mail", opts...)
		urdr.React(mail, accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
			mu.Lock()
			defer mu.Unlock()
			count++
			return nil
		})
		running, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			app.Run(running)
			close(done)
		}()
		defer func() {
			cancel()
			<-done
		}()
		res, err := deposit.Execute(ctx, depositReq(strconv.Itoa(int(amount)), amount))
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, "every partition passes the deposit", func() bool {
			if n == 1 {
				return passed(t, f.db, "mail", res.Position)
			}
			for i := range n {
				if !passed(t, f.db, "mail#"+strconv.Itoa(i)+"/"+strconv.Itoa(n), res.Position) {
					return false
				}
			}
			return true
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

// While a process with the old partitioning still runs (a rolling deploy),
// repartitioning leaves its position alone: it goes on from where it was
// rather than from the first event.
func TestRepartitioningLeavesARunningOldProcessWhereItWas(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureOn(t, partitioned)
	f.migrate(t)
	// start runs the reactor in n partitions, counting its reactions.
	start := func(n int) (*atomic.Int64, *urdr.Command[Account, *testv1.DepositRequest]) {
		app := urdr.New(f.another())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
		var opts []urdr.ReactorOption
		if n > 1 {
			opts = append(opts, urdr.WithPartitions(n))
		}
		var count atomic.Int64
		urdr.React(urdr.NewReactor(app, "mail", opts...), accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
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

	start(3)
	eventually(t, "the new process moves onto its partitions", func() bool {
		var n int
		if err := f.db.QueryRow(`SELECT count(*) FROM urdr_projections WHERE name LIKE 'mail#%'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 3
	})
	res, err := deposit.Execute(ctx, depositReq("1", 3))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the old process passes the new deposit", func() bool { return passed(t, f.db, "mail", res.Position) })
	if got := old.Load(); got != 3 {
		t.Errorf("the old process reacted %d times, want 3: the new deposit only, not the first ones again", got)
	}
}
