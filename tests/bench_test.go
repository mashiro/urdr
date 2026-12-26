package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// The benchmarks measure urdr's main paths on PostgreSQL: running
// commands, reading streams, and
// background work catching up. go test runs them only when asked with
// -bench (mise run bench), never in mise run test.

// newDB creates an empty PostgreSQL database for the benchmark and returns
// a way to open stores on it.
type newDB func(b *testing.B) func() urdr.Cell

// onStores runs fn on a fresh PostgreSQL database.
func onStores(b *testing.B, fn func(b *testing.B, newDB newDB)) {
	b.Run("postgres", func(b *testing.B) {
		fn(b, func(b *testing.B) func() urdr.Cell {
			pool := postgrestest.Pool(b, 32)
			cell, err := postgres.NewCell(b.Context(), pool)
			if err != nil {
				b.Fatal(err)
			}
			return func() urdr.Cell { return cell }
		})
	})
}

// bench is an app with the account stream, a deposit command and a no-op command, on a migrated database.
type bench struct {
	app      *urdr.App
	accounts *urdr.Stream[Account, *testv1.AccountEvent]
	deposit  *urdr.Command[Account, *testv1.DepositRequest]
	// touch decides no event, so it only records its outcome.
	touch *urdr.Command[Account, *testv1.NoopRequest]
}

// newBench sets up a bench on the store. Several may share a database.
func newBench(b *testing.B, s urdr.Cell, opts ...func(*bench)) *bench {
	b.Helper()
	app := urdr.New(s)
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	bn := &bench{
		app:      app,
		accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test")),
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

// BenchmarkExecute measures appends, retries and contention.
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
		keyed := func(b *testing.B) *urdr.Command[Account, *testv1.DepositRequest] {
			app := urdr.New(newDB(b)())
			accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
			deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit,
				urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"))
			if err := app.Migrate(ctx); err != nil {
				b.Fatal(err)
			}
			return deposit
		}
		b.Run("stream-keyed", func(b *testing.B) {
			deposit := keyed(b)
			for b.Loop() {
				id := urdr.NewID()
				if _, err := deposit.Execute(ctx, withID(depositReq(id, 1), id)); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("one-stream-keyed-parallel", func(b *testing.B) {
			deposit := keyed(b)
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
// running background observer has applied it, as a client reading its
// own write does: the latency from a command to its read model.
func BenchmarkExecuteAndAwait(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		var ledger *urdr.View
		bn := newBench(b, newDB(b)(), func(bn *bench) {
			ledger = urdr.NewView(bn.app, "ledger")
			urdr.ObserveBatch(ledger, bn.accounts, checkPositions)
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
func catchUp(b *testing.B, newDB newDB) (*urdr.App, *urdr.Stream[Account, *testv1.AccountEvent], []string) {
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
	db := open()
	keys := make([]string, db.Shards())
	for left := b.N; left > 0; left -= eventsPerStream {
		res, err := deposits.Execute(ctx, depositReq(urdr.NewID(), int64(min(left, eventsPerStream))))
		if err != nil {
			b.Fatal(err)
		}
		ks, err := db.ShardOf(tokens.End(b, res.Token))
		if err != nil {
			b.Fatal(err)
		}
		keys[ks] = res.Token
	}
	app := urdr.New(db)
	return app, urdr.NewStream[Account, *testv1.AccountEvent](app, "account"), keys
}

func checkPositions(_ context.Context, batch []urdr.Delivery[*testv1.AccountEvent]) error {
	for _, e := range batch {
		if e.Position == "" {
			return errors.New("missing position")
		}
	}
	return nil
}

func BenchmarkCatchUp(b *testing.B) {
	onStores(b, func(b *testing.B, newDB newDB) {
		b.Run("observe-batch", func(b *testing.B) {
			app, accounts, token := catchUp(b, newDB)
			ledger := urdr.NewView(app, "ledger")
			urdr.ObserveBatch(ledger, accounts, checkPositions)
			b.StopTimer()
			if err := app.Migrate(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			urdrtest.Run(b, app)
			for _, pos := range token {
				if pos != "" {
					await(b, ledger, pos)
				}
			}
		})
		b.Run("rebuild", func(b *testing.B) {
			_, accounts, _ := catchUp(b, newDB)
			if err := accounts.ReplayBatch(b.Context(), checkPositions); err != nil {
				b.Fatal(err)
			}
		})
		reactor := func(opts ...urdr.GroupOption) func(b *testing.B) {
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
			done := reactions(b, app, accounts, func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
				_, rejected, err := mirror.Send(ctx, r.A, "mirror", depositReq(r.ID, 1))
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

// reactions signals when the group has handled b.N events.
func reactions(b *testing.B, app *urdr.App, accounts *urdr.Stream[Account, *testv1.AccountEvent],
	react func(context.Context, reacting.Event[*testv1.AccountEvent]) error, opts ...urdr.GroupOption) <-chan struct{} {
	b.Helper()
	done := make(chan struct{})
	var n atomic.Int64
	r := urdr.NewAction(app, "bench", opts...)
	reacting.OnEvery(r, accounts, "bench", func(ctx context.Context, re reacting.Event[*testv1.AccountEvent]) error {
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

// await waits until the observer has applied all events named in token.
func await(b *testing.B, p *urdr.View, token string) {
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
