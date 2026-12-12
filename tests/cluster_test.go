package urdr_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

func accountCluster(t *testing.T, dir *postgres.Store, dbs map[string]*postgres.Store) *postgres.Cluster {
	t.Helper()
	c, err := postgres.OpenCluster(t.Context(), dir, postgres.ClusterConfig{Domain: "accounts", StreamType: "account", Buckets: 12}, dbs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func clusterFixture(c *postgres.Cluster) *fixture {
	app := urdr.NewCluster(c)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	accounts.SnapshotEvery(2, "1")
	return &fixture{
		app: app, accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)),
	}
}

func TestClusterExpansion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	dir, a, b := postgrestest.Open(t), postgrestest.Open(t), postgrestest.Open(t)
	// Independent cluster handles share only PostgreSQL state.
	left := accountCluster(t, dir, map[string]*postgres.Store{"a": a})
	right := accountCluster(t, postgres.New(dir.Pool()), map[string]*postgres.Store{"a": postgres.New(a.Pool())})
	x, y := clusterFixture(left), clusterFixture(right)
	var receipts sync.Map
	start := func(f *fixture) *urdr.Reactor {
		r := urdr.NewReactor(f.app, "balances")
		urdr.ObserveBatch(r, f.accounts, func(_ context.Context, batch []urdr.Delivery[*testv1.AccountEvent]) error {
			for _, d := range batch {
				receipts.Store(d.Position, d.Version)
			}
			return nil
		})
		f.migrate(t)
		urdrtest.Run(t, f.app)
		return r
	}
	rx, ry := start(x), start(y)
	// Bucket zero is the first to move. Bucket eleven stays with a.
	first := withID(depositReq("11", 7), "first")
	old, err := x.deposit.Execute(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	if err := ry.Await(ctx, old.Token); err != nil {
		t.Fatal(err)
	}
	bad := withID(depositReq("11", -1), "bad")
	if _, err := x.deposit.Execute(ctx, bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	if err := left.Add(ctx, "b", b); err != nil {
		t.Fatal(err)
	}
	if err := left.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, err = y.accounts.StateAt(ctx, "11", 0)
	wantCode(t, err, connect.CodeUnavailable)
	_, err = y.deposit.Execute(ctx, depositReq("11", 99))
	wantCode(t, err, connect.CodeUnavailable)
	if err := right.Add(ctx, "b", postgres.New(b.Pool())); err != nil {
		t.Fatal(err)
	}
	if err := right.WaitRebalanced(ctx); err != nil {
		t.Fatal(err)
	}
	next, err := y.deposit.Execute(ctx, withID(depositReq("11", 5), "second"))
	if err != nil || next.Version != 2 || next.State.Balance != 12 {
		t.Fatal(next, err)
	}
	src, local, err := store.PositionSource(next.Token)
	orig, prev, _ := store.PositionSource(old.Token)
	if err != nil || src == orig || local != prev {
		t.Fatalf("expected identical local positions on distinct sources: %q %q", next.Token, old.Token)
	}
	replay, err := x.deposit.Execute(ctx, first)
	if err != nil || replay.State.Balance != 7 || replay.Version != 1 || replay.Token != old.Token {
		t.Fatal(replay, err)
	}
	for _, key := range []string{"first", "bad"} {
		if _, err := y.deposit.Execute(ctx, withID(depositReq("11", 99), key)); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("changed payload %s: %v", key, err)
		}
	}
	for _, tok := range []string{replay.Token, next.Token} {
		if err := rx.Await(ctx, tok); err != nil {
			t.Fatal(err)
		}
		if _, ok := receipts.Load(tok); !ok {
			t.Fatal("missing receipt", tok)
		}
	}
	if err := rx.Await(ctx, store.ScopePosition("unknown", local)); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	st, v, err := x.accounts.StateAt(ctx, "11", 0)
	if err != nil || v != 2 || st.Balance != 12 {
		t.Fatal(st, v, err)
	}
	page, err := x.accounts.History(ctx, "11", 0, 0)
	if err != nil || len(page.Events) != 2 || page.Events[0].Origin != orig {
		t.Fatal(page, err)
	}
	urdrtest.Settle(t, x.app)
	seen := map[string]int{}
	if err := x.accounts.Replay(ctx, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error { seen[d.Position]++; return nil }); err != nil || len(seen) != 2 || seen[old.Token] != 1 || seen[next.Token] != 1 {
		t.Fatal(seen, err)
	}
	// A simultaneous duplicate through independent engines appends once.
	duplicate := withID(depositReq("11", 1), "concurrent")
	results := make(chan urdr.Result[Account], 2)
	for _, f := range []*fixture{x, y} {
		go func() {
			res, err := f.deposit.Execute(ctx, duplicate)
			if err != nil {
				t.Errorf("concurrent command: %v", err)
			}
			results <- res
		}()
	}
	one, two := <-results, <-results
	if one.Version != 3 || two.Version != 3 || one.Token != two.Token || one.State.Balance != 13 || two.State.Balance != 13 {
		t.Fatal(one, two)
	}
	urdrtest.Settle(t, x.app)
	dir.Close()
	b.Close()
	if _, err := x.deposit.Execute(ctx, depositReq("11", 9)); err == nil {
		t.Fatal("failed owner replaced")
	}
	cold, err := x.deposit.Execute(ctx, withID(depositReq("17", 1), "cold"))
	if err != nil {
		t.Fatal(err)
	}
	if err := ry.Await(ctx, cold.Token); err != nil {
		t.Fatal(err)
	}
	if s, _, err := y.accounts.StateAt(ctx, "17", 0); err != nil || s.Balance != 1 {
		t.Fatal(s, err)
	}
}

// With a single shard both logs start at 0:1. Hold one acknowledgement
// across shutdown while the other source makes durable progress.
func TestClusterRestart(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			dir := postgrestest.Open(t)
			a, b := postgrestest.Pool(t), postgrestest.Pool(t)
			open := func() *postgres.Cluster {
				return accountCluster(t, dir, map[string]*postgres.Store{
					"a": postgres.New(a, postgres.WithShards(1)), "b": postgres.New(b, postgres.WithShards(1)),
				})
			}
			c := open()
			if err := c.WaitRebalanced(ctx); err != nil {
				t.Fatal(err)
			}
			register := func(f *fixture, handle func(context.Context, urdr.Delivery[*testv1.AccountEvent]) error) *urdr.Reactor {
				r := urdr.NewReactor(f.app, "journal")
				if mode == "single" {
					urdr.Observe(r, f.accounts, handle)
				} else {
					urdr.ObserveBatch(r, f.accounts, func(ctx context.Context, events []urdr.Delivery[*testv1.AccountEvent]) error {
						for _, d := range events {
							if err := handle(ctx, d); err != nil {
								return err
							}
						}
						return nil
					})
				}
				f.migrate(t)
				return r
			}
			f := clusterFixture(c)
			interrupted := make(chan string, 1)
			r := register(f, func(ctx context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				if d.ID == "17" {
					return nil
				}
				select {
				case interrupted <- d.Position:
				case <-ctx.Done():
					return ctx.Err()
				}
				<-ctx.Done()
				return ctx.Err()
			})
			stop := run(t, f.app)
			pending, err := f.deposit.Execute(ctx, depositReq("11", 5))
			if err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-interrupted:
				if got != pending.Token {
					t.Fatal(got)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			done, err := f.deposit.Execute(ctx, depositReq("17", 1))
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Await(ctx, done.Token); err != nil {
				t.Fatal(err)
			}
			wait, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			err = r.Await(wait, pending.Token)
			cancel()
			if err == nil || wait.Err() != context.DeadlineExceeded {
				t.Fatalf("other source satisfied pending wait: %v", err)
			}
			stop()
			if !passed(t, a, "journal", done.Token) || passed(t, b, "journal", pending.Token) {
				t.Fatal("progress crossed sources")
			}
			c.Close()
			dir.Close()
			// Cold start without the directory, including a previously unseen ID.
			restarted := clusterFixture(open())
			var delivered sync.Map
			next := register(restarted, func(_ context.Context, d urdr.Delivery[*testv1.AccountEvent]) error {
				delivered.Store(d.Position, d.Version)
				return nil
			})
			urdrtest.Run(t, restarted.app)
			if err := next.Await(ctx, pending.Token); err != nil {
				t.Fatal(err)
			}
			if _, ok := delivered.Load(pending.Token); !ok {
				t.Fatal("missing redelivery")
			}
			if _, ok := delivered.Load(done.Token); ok {
				t.Fatal("lost acknowledged checkpoint")
			}
			cold, err := restarted.deposit.Execute(ctx, withID(depositReq("15", 3), "offline"))
			if err != nil {
				t.Fatal(err)
			}
			if err := next.Await(ctx, cold.Token); err != nil {
				t.Fatal(err)
			}
			urdrtest.Settle(t, restarted.app)
		})
	}
}

func TestClusterLimits(t *testing.T) {
	t.Parallel()
	c := accountCluster(t, postgrestest.Open(t), map[string]*postgres.Store{"a": postgrestest.Open(t)})
	f := clusterFixture(c)
	for feature, register := range map[string]func(){
		"stream type":  func() { urdr.NewStream[Account, *testv1.AccountEvent](f.app, "other") },
		"unique":       func() { urdr.NewUnique(f.app, "email") },
		"two streams":  func() { newTransfer(f) },
		"skip history": func() { urdr.NewReactor(f.app, "only-new", urdr.WithNewEventsOnly()) },
	} {
		if panics(register) == nil {
			t.Errorf("accepted %s", feature)
		}
	}
	open := testv1.NewAccountServiceOpenCommand(f.accounts, Account.OpenAccount)
	_, err := open.Execute(t.Context(), withID(openReq("", "a@example.org"), "retry"))
	wantCode(t, err, connect.CodeInvalidArgument)
	wantCode(t, f.deposit.ScheduleAt(t.Context(), "timer", time.Now(), depositReq("a", 1)), connect.CodeFailedPrecondition)
	wantCode(t, f.accounts.Delete(t.Context(), "a"), connect.CodeFailedPrecondition)
}
