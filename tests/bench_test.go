package urdr_test

import (
	"context"
	"fmt"
	"sync/atomic"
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

// The benchmarks measure urdr's main paths on PostgreSQL: running
// commands (inline SQL projection and StreamView), reading streams, and
// background work catching up. go test runs them only when asked with
// -bench (mise run bench), never in mise run test.

// newDB creates an empty PostgreSQL database for the benchmark and returns
// a way to open stores on it.
type newDB func(b *testing.B) func() store.Store

// onStores runs fn on a fresh PostgreSQL database.
func onStores(b *testing.B, fn func(b *testing.B, newDB newDB)) {
	b.Run("postgres", func(b *testing.B) {
		fn(b, func(b *testing.B) func() store.Store {
			pool := postgrestest.Pool(b, 32)
			return func() store.Store { return postgres.New(pool) }
		})
	})
}

// bench is an app with the account stream, a deposit command and the
// inline projection of balances, on a migrated database.
type bench struct {
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	deposit  *urdr.Command[Account, *testv1.DepositRequest]
	// touch decides no event, so it only records its outcome.
	touch *urdr.Command[Account, *testv1.NoopRequest]
}

// newBench sets up a bench on the store. Several may share a database.
func newBench(b *testing.B, s store.Store, opts ...func(*bench)) *bench {
	b.Helper()
	app := urdr.New(s)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "balances"), accounts, projectBalances)
	bn := &bench{
		app:      app,
		accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId)),
		touch: urdr.NewCommand(accounts, (*testv1.NoopRequest).GetAccountId,
			func(Account, context.Context, *testv1.NoopRequest) ([]*testv1.AccountEvent, error) { return nil, nil },
			urdr.WithCommandID((*testv1.NoopRequest).GetCommandId, (*testv1.NoopRequest).SetCommandId)),
	}
	for _, opt := range opts {
		opt(bn)
	}
	ctx := b.Context()
	if err := app.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	if _, err := postgres.Pool(s).Exec(ctx, `CREATE TABLE IF NOT EXISTS balances (account_id text PRIMARY KEY, balance bigint NOT NULL)`); err != nil {
		b.Fatal(err)
	}
	return bn
}

// snapshotEvery makes newBench store the accounts' state every n versions.
func snapshotEvery(n uint64) func(*bench) {
	return func(bn *bench) { bn.accounts.SnapshotEvery(n, "account-1") }
}

// fill deposits into a new account n times and returns its id.
func (bn *bench) fill(b *testing.B, n int) string {
	b.Helper()
	id := urdr.NewID()
	for range n {
		if _, err := bn.deposit.Execute(b.Context(), depositReq(id, 1)); err != nil {
			b.Fatal(err)
		}
	}
	return id
}

// BenchmarkExecute runs deposits: each on a new stream, each with a new
// command id on one existing stream, a command that decides no event and only
// records its outcome, with StreamView
// (batched inline materialized view with no view read-before-write), one repeated with
// its command id (replaying the recorded outcome), on new streams from
// GOMAXPROCS goroutines, and on one stream from GOMAXPROCS goroutines, which
// race and re-decide: with command ids and a StreamView, and without command
// ids with the inline projection.
func BenchmarkExecute(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		open := newDB(b)
		bn := newBench(b, open())
		ctx := b.Context()
		b.Run("new-stream", func(b *testing.B) {
			for b.Loop() {
				id := urdr.NewID()
				if _, err := bn.deposit.Execute(ctx, withID(depositReq(id, 1), id)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("existing-stream", func(b *testing.B) {
			id := bn.fill(b, 1)
			for b.Loop() {
				if _, err := bn.deposit.Execute(ctx, withID(depositReq(id, 1), urdr.NewID())); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("no-op", func(b *testing.B) {
			id := bn.fill(b, 1)
			for b.Loop() {
				if _, err := bn.touch.Execute(ctx, testv1.NoopRequest_builder{AccountId: id, CommandId: urdr.NewID()}.Build()); err != nil {
					b.Fatal(err)
				}
			}
		})
		// viewed is a deposit with a command id on an app whose only read
		// model is a StreamView.
		viewed := func(b *testing.B) *urdr.Command[Account, *testv1.DepositRequest] {
			app := urdr.New(newDB(b)())
			accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			urdr.NewStreamView(app, accounts, "account_views", func(id string, a Account) *testv1.AccountView {
				return testv1.AccountView_builder{
					AccountId: id,
					Email:     a.Email,
					Balance:   a.Balance,
					Active:    a.Open,
				}.Build()
			}, urdr.WithIndexes(
				urdr.IntIndex("balance", (*testv1.AccountView).GetBalance),
			))
			deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
				urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId))
			if err := app.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			return deposit
		}
		b.Run("stream-view", func(b *testing.B) {
			deposit := viewed(b)
			for b.Loop() {
				id := urdr.NewID()
				if _, err := deposit.Execute(ctx, withID(depositReq(id, 1), id)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("one-stream-view-parallel", func(b *testing.B) {
			deposit := viewed(b)
			id := urdr.NewID()
			var aborted atomic.Int64
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := deposit.Execute(ctx, withID(depositReq(id, 1), urdr.NewID()))
					if connect.CodeOf(err) == connect.CodeAborted {
						aborted.Add(1)
					} else if err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.ReportMetric(float64(aborted.Load())/float64(b.N), "aborted/op")
		})
		b.Run("replay", func(b *testing.B) {
			req := withID(depositReq(urdr.NewID(), 1), urdr.NewID())
			if _, err := bn.deposit.Execute(ctx, req); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				if _, err := bn.deposit.Execute(ctx, req); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("parallel", func(b *testing.B) {
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					id := urdr.NewID()
					if _, err := bn.deposit.Execute(ctx, withID(depositReq(id, 1), id)); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
		hot := newBench(b, open(), snapshotEvery(100))
		b.Run("one-stream-parallel", func(b *testing.B) {
			id := urdr.NewID()
			var aborted atomic.Int64
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					_, err := hot.deposit.Execute(ctx, depositReq(id, 1))
					if connect.CodeOf(err) == connect.CodeAborted {
						// Lost the race more times than the app retries.
						aborted.Add(1)
					} else if err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.ReportMetric(float64(aborted.Load())/float64(b.N), "aborted/op")
		})
	})
}

// BenchmarkRead reads streams: a stream's current state from its events,
// and from a snapshot and the events after it, and a page of its history
// in each direction.
func BenchmarkRead(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		open := newDB(b)
		bn := newBench(b, open())
		ctx := b.Context()
		for _, n := range []int{10, 100, 1000} {
			id := bn.fill(b, n)
			b.Run(fmt.Sprintf("state/events=%d", n), func(b *testing.B) {
				for b.Loop() {
					if _, _, err := bn.accounts.StateAt(ctx, id, 0); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
		snap := newBench(b, open(), snapshotEvery(100))
		// The latest snapshot is at 1000, 50 events before the end.
		long := snap.fill(b, 1050)
		b.Run("state/events=1050/snapshot-every=100", func(b *testing.B) {
			for b.Loop() {
				if _, _, err := snap.accounts.StateAt(ctx, long, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("history/limit=100", func(b *testing.B) {
			for b.Loop() {
				if _, err := snap.accounts.History(ctx, long, 500, 100); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("history-before/limit=100", func(b *testing.B) {
			for b.Loop() {
				if _, err := snap.accounts.HistoryBefore(ctx, long, 0, 100); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

// BenchmarkExecuteAndAwait runs a deposit on a new stream and waits until a
// running background projection has applied it, as a client reading its
// own write does: the latency from a command to its read model.
func BenchmarkExecuteAndAwait(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		var ledger *urdr.Background
		bn := newBench(b, newDB(b)(), func(bn *bench) {
			ledger = urdr.NewBackground(bn.app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
			urdr.On(ledger, bn.accounts, projectLedger)
		})
		urdrtest.Run(b, bn.app)
		ctx := b.Context()
		for b.Loop() {
			res, err := bn.deposit.Execute(ctx, depositReq(urdr.NewID(), 1))
			if err != nil {
				b.Fatal(err)
			}
			await(b, ledger, res.Token)
		}
	})
}

// eventsPerStream is how many events a catch-up benchmark's streams hold.
const eventsPerStream = 100

// catchUp stores b.N deposits on a new database, eventsPerStream to a
// stream, and returns an app on it with the account stream and a token
// naming all shards' heads.
func catchUp(b *testing.B, newDB newDB) (*urdr.App, *urdr.Stream[Account, *testv1.AccountEvent], string) {
	b.Helper()
	b.StopTimer()
	defer b.StartTimer()
	open := newDB(b)
	ctx := b.Context()
	// One command appends a stream's events at once, to store them fast.
	writer := urdr.New(open())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](writer, "account")
	deposits := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId,
		func(_ Account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
			events := make([]*testv1.AccountEvent, cmd.GetAmount())
			for i := range events {
				events[i] = testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build()
			}
			return events, nil
		})
	if err := writer.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	var keys []store.EventKey
	for left := b.N; left > 0; left -= eventsPerStream {
		res, err := deposits.Execute(ctx, depositReq(urdr.NewID(), int64(min(left, eventsPerStream))))
		if err != nil {
			b.Fatal(err)
		}
		ks, err := store.ParseToken(res.Token)
		if err != nil {
			b.Fatal(err)
		}
		keys = append(keys, ks...)
	}
	app := urdr.New(open())
	source, err := app.Store().Source(ctx)
	if err != nil {
		b.Fatal(err)
	}
	return app, urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), store.ScopePosition(source, store.FormatToken(keys...))
}

// BenchmarkCatchUp measures a follower passing events already stored, per
// event: a background projection writing a row for each, an inline
// projection rebuilt from them, and reactors doing nothing, doing nothing
// with 4 workers, and sending a command to another stream.
func BenchmarkCatchUp(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		b.Run("projection", func(b *testing.B) {
			app, accounts, token := catchUp(b, newDB)
			ledger := urdr.NewBackground(app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
			urdr.On(ledger, accounts, projectLedger)
			b.StopTimer()
			if err := app.Migrate(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			urdrtest.Run(b, app)
			await(b, ledger, token)
		})
		b.Run("rebuild", func(b *testing.B) {
			app, accounts, _ := catchUp(b, newDB)
			ledger := urdr.NewInline(app, "ledger", urdr.WithSchema(ledgerTable, "ledger"))
			urdr.On(ledger, accounts, projectLedger)
			b.StopTimer()
			if err := app.Migrate(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if err := ledger.Rebuild(b.Context()); err != nil {
				b.Fatal(err)
			}
		})
		reactor := func(opts ...urdr.ReactorOption) func(b *testing.B) {
			return func(b *testing.B) {
				app, accounts, _ := catchUp(b, newDB)
				done := reactions(b, app, accounts, nil, opts...)
				urdrtest.Run(b, app)
				wait(b, done)
			}
		}
		b.Run("reactor", reactor())
		b.Run("reactor/workers=4", reactor(urdr.WithWorkers(4)))
		b.Run("reactor/send", func(b *testing.B) {
			app, accounts, _ := catchUp(b, newDB)
			mirrors := urdr.NewStream[Account, *testv1.AccountEvent](app, "mirror")
			mirror := urdr.NewCommand(mirrors, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
			done := reactions(b, app, accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
				_, rejected, err := mirror.Send(ctx, r, depositReq(r.ID, 1))
				if rejected != nil {
					return rejected
				}
				return err
			})
			urdrtest.Run(b, app)
			wait(b, done)
		})
	})
}

// BenchmarkStreamViewRebuild measures the rebuild of a stream view, per
// event: three events to a stream.
func BenchmarkStreamViewRebuild(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		b.StopTimer()
		open := newDB(b)
		ctx := b.Context()
		app := urdr.New(open())
		accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
		deposits := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId,
			func(_ Account, _ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
				events := make([]*testv1.AccountEvent, cmd.GetAmount())
				for i := range events {
					events[i] = testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build()
				}
				return events, nil
			})
		sv := urdr.NewStreamView(app, accounts, "account_bench", projectAccountView)
		if err := app.Migrate(ctx); err != nil {
			b.Fatal(err)
		}
		for left := b.N; left > 0; left -= 3 {
			if _, err := deposits.Execute(ctx, depositReq(urdr.NewID(), int64(min(left, 3)))); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		if err := sv.Rebuild(ctx); err != nil {
			b.Fatal(err)
		}
	})
}

// reactions registers a reactor running react (or nothing) on the
// accounts' events, and returns a channel closed once it has reacted to
// b.N of them.
func reactions(b *testing.B, app *urdr.App, accounts *urdr.Stream[Account, *testv1.AccountEvent],
	react func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error, opts ...urdr.ReactorOption) <-chan struct{} {
	b.Helper()
	done := make(chan struct{})
	var n atomic.Int64
	r := urdr.NewReactor(app, "bench", opts...)
	urdr.React(r, accounts, func(ctx context.Context, re urdr.Reaction[*testv1.AccountEvent]) error {
		if react != nil {
			if err := react(ctx, re); err != nil {
				return err
			}
		}
		if n.Add(1) == int64(b.N) {
			close(done)
		}
		return nil
	})
	return done
}

// waitFor is how long a benchmark waits for background work before failing
// rather than hanging: a reaction that keeps failing is retried for ever.
const waitFor = 5 * time.Minute

// await waits until the projection has applied all events named in token.
func await(b *testing.B, p *urdr.Background, token string) {
	b.Helper()
	ctx, cancel := context.WithTimeout(b.Context(), waitFor)
	defer cancel()
	if err := p.Await(ctx, token); err != nil {
		b.Fatal(err)
	}
}

// wait waits until done is closed.
func wait(b *testing.B, done <-chan struct{}) {
	b.Helper()
	select {
	case <-done:
	case <-time.After(waitFor):
		b.Fatalf("background work did not finish within %v", waitFor)
	}
}

// BenchmarkViewReadMany compares the same requested rows, including decoding,
// using repeated Get calls or one GetMany. Each operation is a complete page.
func BenchmarkViewReadMany(b *testing.B) {
	for _, size := range []int{10, 100} {
		b.Run(fmt.Sprintf("keys=%d", size), func(b *testing.B) {
			s := postgres.New(postgrestest.Pool(b, 8))
			app := urdr.New(s)
			stream := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			view := urdr.NewStreamView(app, stream, "batch_read", func(id string, a Account) *testv1.AccountView {
				return testv1.AccountView_builder{AccountId: id, Balance: a.Balance}.Build()
			})
			deposit := urdr.NewCommand(stream, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
			if err := app.Migrate(b.Context()); err != nil {
				b.Fatal(err)
			}
			keys := make([]string, size)
			for i := range keys {
				keys[i] = fmt.Sprint(i)
				if _, err := deposit.Execute(b.Context(), depositReq(keys[i], 100)); err != nil {
					b.Fatal(err)
				}
			}
			b.Run("Get-loop", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					for _, id := range keys {
						_, ok, err := view.Get(b.Context(), id)
						if err != nil || !ok {
							b.Fatalf("Get: %v %v", ok, err)
						}
					}
				}
			})
			b.Run("GetMany", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					rows, err := view.GetMany(b.Context(), keys)
					if err != nil || len(rows) != size {
						b.Fatalf("GetMany: %d %v", len(rows), err)
					}
				}
			})
		})
	}
}
