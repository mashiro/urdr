package urdr_test

import (
	"context"
	"database/sql"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// These tests run the application on stores whose Signal and Leases
// fail in each way they may (package coordtest's): what is stored must
// come out the same, only later or with work done twice. What each
// adapter does with them, call by call, is package storetest's to check.

const appliedTable = `CREATE TABLE applied (position bigint NOT NULL, process text NOT NULL)`

// replica is one of several processes of the application on a fixture's
// database: its own store, the account stream with its commands, a
// background projection that records each event it applies in applied
// (which has no key, so an event applied twice is two rows), and a
// reactor that deposits 100, a step's result, into each account opened.
type replica struct {
	app     *urdr.App
	open    *urdr.Command[Account, *testv1.OpenRequest]
	applied *urdr.Background
}

// reactionCounts counts the reactions to each event, in every process.
type reactionCounts struct {
	mu sync.Mutex
	n  map[uint64]int
}

func newReplica(f *fixture, name string, seen *reactionCounts, opts ...urdr.ReactorOption) *replica {
	app := urdr.New(f.another())
	accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
	urdr.On(urdr.NewInline(app, "balances"), accounts, projectBalances)
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, Account.Deposit)
	applied := urdr.NewBackground(app, "applied")
	urdr.On(applied, accounts, func(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO applied (position, process) VALUES ($1, $2)`, e.Position, name)
		return err
	})
	urdr.React(urdr.NewReactor(app, "bonus", opts...), accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		seen.mu.Lock()
		seen.n[r.Position]++
		seen.mu.Unlock()
		switch r.Event.WhichEvent() {
		case testv1.AccountEvent_Opened_case:
			// What it deposits is a step's result: of the processes that
			// run the step at once, the first one's is recorded, and all
			// of them go on with it.
			bonus, err := urdr.StepResult(ctx, r, "bonus", func(context.Context) (*testv1.DepositRequest, error) {
				return depositReq(r.ID, 100), nil
			})
			if err != nil {
				return err
			}
			_, _, err = deposit.Send(ctx, r, bonus)
			return err
		case testv1.AccountEvent_Deposited_case, testv1.AccountEvent_Withdrawn_case, testv1.AccountEvent_MoneyIn_case:
		}
		return nil
	})
	return &replica{
		app:     app,
		open:    urdr.NewCommand(accounts, (*testv1.OpenRequest).GetAccountId, Account.OpenAccount),
		applied: applied,
	}
}

// checkOnce fails the test unless each of the accounts was opened and
// got its 100 once, every event was applied once, and every one of them
// reacted to.
func checkOnce(t *testing.T, f *fixture, p *replica, accounts int, seen *reactionCounts) {
	t.Helper()
	// Twice the tests' usual time: every step waits for a poll.
	deadline := time.Now().Add(20 * time.Second)
	events := 2 * accounts
	for {
		var applied, sum int
		if err := f.db.QueryRow(`SELECT count(*) FROM applied`).Scan(&applied); err != nil {
			t.Fatal(err)
		}
		if err := f.db.QueryRow(`SELECT coalesce(sum(balance), 0) FROM balances`).Scan(&sum); err != nil {
			t.Fatal(err)
		}
		if applied >= events && sum >= 100*accounts {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 20 seconds %d events are applied and the balances add up to %d, want %d and %d", applied, sum, events, 100*accounts)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Whatever is still on its way, such as a second process's reaction
	// to an event the first has recorded.
	for range 2 {
		eventually(t, "the projection and the reactor have passed every event", func() bool {
			status, err := p.app.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, progress := range append(status.Projections, status.Reactors...) {
				if progress.Behind > 0 {
					return false
				}
			}
			return true
		})
		time.Sleep(100 * time.Millisecond)
	}
	var applied, distinct int
	if err := f.db.QueryRow(`SELECT count(*), count(DISTINCT position) FROM applied`).Scan(&applied, &distinct); err != nil {
		t.Fatal(err)
	}
	if applied != events || distinct != events {
		t.Errorf("applied holds %d rows for %d events, want %d for %d: each event applied once", applied, distinct, events, events)
	}
	for i := range accounts {
		if got := f.balance(t, strconv.Itoa(i)); got != 100 {
			t.Errorf("account %d holds %d, want 100: its deposit sent once", i, got)
		}
	}
	var stored int
	if err := f.db.QueryRow(`SELECT count(*) FROM urdr_events`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != events {
		t.Errorf("%d events are stored, want %d", stored, events)
	}
	seen.mu.Lock()
	defer seen.mu.Unlock()
	if len(seen.n) != events {
		t.Errorf("%d events were reacted to, want %d: none skipped", len(seen.n), events)
	}
}

// With a Signal that loses every notice, or fails, a process still finds
// what another did, and what it did itself, by looking at the database:
// later, and the same.
func TestASignalThatLosesEveryNoticeOnlyDelays(t *testing.T) {
	t.Parallel()
	for name, signal := range map[string]func() (coord.Signal, *atomic.Int64){
		"lost": func() (coord.Signal, *atomic.Int64) { s := &coordtest.LostSignal{}; return s, &s.Published },
		"down": func() (coord.Signal, *atomic.Int64) { s := &coordtest.DownSignal{}; return s, &s.Published },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var published []*atomic.Int64
			var mu sync.Mutex
			f := newFixtureWith(t, func() (coord.Signal, coord.Leases) {
				s, n := signal()
				mu.Lock()
				published = append(published, n)
				mu.Unlock()
				return s, nil
			}, nil)
			f.migrate(t, appliedTable)
			seen := &reactionCounts{n: map[uint64]int{}}
			// One process runs the background work, another the commands.
			worker, writer := newReplica(f, "worker", seen), newReplica(f, "writer", seen)
			run(t, worker.app)
			const accounts = 8
			for i := range accounts {
				if _, err := writer.open.Execute(t.Context(), openReq(strconv.Itoa(i), "a@example.com")); err != nil {
					t.Fatal(err)
				}
			}
			checkOnce(t, f, worker, accounts, seen)
			mu.Lock()
			defer mu.Unlock()
			var n int64
			for _, p := range published {
				n += p.Load()
			}
			if n == 0 {
				t.Error("nothing was published to the Signal: the stores did not use it")
			}
		})
	}
}

// With Leases that give every process the lease, the processes all do the
// reactors' work at once, and the database records it once.
func TestProcessesThatAllHoldALeaseRecordOnce(t *testing.T) {
	t.Parallel()
	leases := &coordtest.SharedLeases{}
	f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, leases }, []postgrestest.Option{postgrestest.MaxConns(32)})
	f.migrate(t, appliedTable)
	seen := &reactionCounts{n: map[uint64]int{}}
	var procs []*replica
	for i := range 3 {
		p := newReplica(f, "process-"+strconv.Itoa(i), seen, urdr.WithPartitions(2))
		run(t, p.app)
		procs = append(procs, p)
	}
	const accounts = 24
	var wg sync.WaitGroup
	for i := range accounts {
		wg.Go(func() {
			if _, err := procs[i%len(procs)].open.Execute(t.Context(), openReq(strconv.Itoa(i), "a@example.com")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	checkOnce(t, f, procs[0], accounts, seen)
	if leases.Granted.Load() == 0 {
		t.Error("no lease was asked for: the stores did not use the Leases")
	}
	seen.mu.Lock()
	defer seen.mu.Unlock()
	total := 0
	for _, n := range seen.n {
		total += n
	}
	t.Logf("%d reactions to %d events by processes that all held the leases", total, len(seen.n))
}

// While the Leases fail, the store takes its database's locks, and the
// reactors go on.
func TestLeasesThatFailLeaveTheDatabasesLocks(t *testing.T) {
	t.Parallel()
	leases := &coordtest.DownLeases{}
	f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, leases }, []postgrestest.Option{postgrestest.MaxConns(16)})
	f.migrate(t, appliedTable)
	seen := &reactionCounts{n: map[uint64]int{}}
	a, b := newReplica(f, "a", seen), newReplica(f, "b", seen)
	run(t, a.app)
	run(t, b.app)
	const accounts = 4
	for i := range accounts {
		if _, err := a.open.Execute(t.Context(), openReq(strconv.Itoa(i), "a@example.com")); err != nil {
			t.Fatal(err)
		}
	}
	checkOnce(t, f, a, accounts, seen)
	if leases.Asked.Load() == 0 {
		t.Error("no lease was asked for: the stores did not use the Leases")
	}
}
