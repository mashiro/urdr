package urdr_test

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/postgres"
)

func TestAPartitionedReactorIsHeldUpOnlyInTheFailingPartition(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	mail := urdr.NewReactor(f.app, "mail", urdr.Partitions(4))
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
	if mail.Err() == nil {
		t.Error("Err() = nil, want the stuck partition's error")
	}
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
	f := newFixture(t)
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
	app := urdr.New(postgres.New(f.pool))
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	urdr.React(urdr.NewReactor(app, "mail", urdr.Partitions(3)), accounts, react)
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
