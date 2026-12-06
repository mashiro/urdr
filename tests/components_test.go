package urdr_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// These tests replace a store's Signal and Leases with ones that fail in
// each way they may: what is stored must come out the same, only later
// or with work done twice.

// lostSignal is a Signal that loses every notice.
type lostSignal struct{ published atomic.Int64 }

func (s *lostSignal) Publish(context.Context, ...coord.Notice) error {
	s.published.Add(1)
	return nil
}

func (s *lostSignal) Listen(ctx context.Context, notify func(coord.Notice)) error {
	notify(coord.NoticeListening)
	<-ctx.Done()
	return ctx.Err()
}

// downSignal is a Signal that fails.
type downSignal struct{ published atomic.Int64 }

var errDown = errors.New("the service is down")

func (s *downSignal) Publish(context.Context, ...coord.Notice) error {
	s.published.Add(1)
	return errDown
}

func (*downSignal) Listen(context.Context, func(coord.Notice)) error { return errDown }

// sharedLeases gives every caller the lease it asks for, so that every
// process believes it holds it.
type sharedLeases struct{ granted atomic.Int64 }

func (l *sharedLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	l.granted.Add(1)
	return sharedLease{}, true, nil
}

type sharedLease struct{}

func (sharedLease) Lost() <-chan struct{}         { return nil }
func (sharedLease) Release(context.Context) error { return nil }

// downLeases is a Leases that fails.
type downLeases struct{ asked atomic.Int64 }

func (l *downLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	l.asked.Add(1)
	return nil, false, errDown
}

const appliedTable = `CREATE TABLE applied (position bigint NOT NULL, process text NOT NULL)`

// replica is one of several processes of the application on a fixture's
// database: its own store, the account stream with its commands, a
// background projection that records each event it applies in applied
// (which has no key, so an event applied twice is two rows), and a
// reactor that deposits 100 into each account opened.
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
			_, _, err := deposit.Send(ctx, r, depositReq(r.ID, 100))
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
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Signal")
	}
	t.Parallel()
	for name, signal := range map[string]func() (coord.Signal, *atomic.Int64){
		"lost": func() (coord.Signal, *atomic.Int64) { s := &lostSignal{}; return s, &s.published },
		"down": func() (coord.Signal, *atomic.Int64) { s := &downSignal{}; return s, &s.published },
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
// reactors' work and the sequencing at once, and the database records it
// once.
func TestProcessesThatAllHoldALeaseRecordOnce(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	leases := &sharedLeases{}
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
	if leases.granted.Load() == 0 {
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
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	leases := &downLeases{}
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
	if leases.asked.Load() == 0 {
		t.Error("no lease was asked for: the stores did not use the Leases")
	}
}

const reactedTable = `CREATE TABLE reacted (position bigint NOT NULL)`

// Two processes that both hold a reactor's lease read the same events
// and react to them at the same time; one records the position, with
// what its reactionCounts write, and the other's writes are rolled back.
func TestReactRecordsOnceWhenTwoProcessesHoldTheLease(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	for _, writes := range []bool{true, false} {
		t.Run("writes="+strconv.FormatBool(writes), func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, &sharedLeases{} }, nil)
			f.migrate(t, reactedTable)
			const events = 3
			var last uint64
			for i := range events {
				res, err := f.deposit.Execute(ctx, depositReq("1", int64(i+1)))
				if err != nil {
					t.Fatal(err)
				}
				last = res.Position
			}
			// Every event is there to read: none held back by a transaction
			// still running elsewhere on the server.
			reader := f.another()
			eventually(t, "the events can be read", func() bool {
				records, _, err := reader.ReadAfter(ctx, 0, 100)
				if err != nil {
					t.Fatal(err)
				}
				return len(records) == events
			})
			// Both have read the events before either records them.
			var reading sync.WaitGroup
			reading.Add(2)
			both := make(chan struct{})
			react := func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				reading.Done()
				select {
				case <-both:
				case <-ctx.Done():
					return 0, nil, ctx.Err()
				}
				if !writes {
					return len(records), nil, nil
				}
				return len(records), func(ctx context.Context, tx *sql.Tx) error {
					for _, r := range records {
						if _, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(r.Position)); err != nil {
							return err
						}
					}
					return nil
				}, nil
			}
			type result struct {
				read, done int
				err        error
			}
			results := make(chan result, 2)
			for _, s := range []store.Store{f.another(), f.another()} {
				go func() {
					read, done, _, err := s.React(ctx, "racer", 100, react)
					results <- result{read, done, err}
				}()
			}
			go func() {
				reading.Wait()
				close(both)
			}()
			recorded := 0
			for range 2 {
				r := <-results
				if r.err != nil {
					t.Fatalf("React: %v (were the two reacting at once?)", r.err)
				}
				if r.read != events {
					t.Errorf("React read %d events, want %d", r.read, events)
				}
				recorded += r.done
			}
			if recorded != events {
				t.Errorf("the two recorded %d events between them, want %d: one of them all, the other none", recorded, events)
			}
			var rows int
			if err := f.db.QueryRow(`SELECT count(*) FROM reacted`).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			want := 0
			if writes {
				want = events
			}
			if rows != want {
				t.Errorf("reacted holds %d rows, want %d: one process's writes", rows, want)
			}
			if !passed(t, f.db, "racer", last) {
				t.Error("the reactor has not passed the last event")
			}
		})
	}
}

// Two processes that both hold a reactor's lease retry the same skipped
// event at the same time; one forgets it, with what its reaction writes,
// and the other finds it forgotten.
func TestRetryReactionWritesOnceWhenTwoProcessesHoldTheLease(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, &sharedLeases{} }, nil)
	f.migrate(t, reactedTable)
	res, err := f.deposit.Execute(ctx, depositReq("1", 1))
	if err != nil {
		t.Fatal(err)
	}
	a, b := f.another(), f.another()
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Skip(ctx, tx, "racer", res.Position, "unlucky"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var reading sync.WaitGroup
	reading.Add(2)
	both := make(chan struct{})
	react := func(ctx context.Context, r store.Record) (func(context.Context, *sql.Tx) error, error) {
		reading.Done()
		select {
		case <-both:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(r.Position))
			return err
		}, nil
	}
	errs := make(chan error, 2)
	for _, s := range []store.Store{a, b} {
		go func() { errs <- s.RetryReaction(ctx, "racer", res.Position, react) }()
	}
	go func() {
		reading.Wait()
		close(both)
	}()
	retried, forgotten := 0, 0
	for range 2 {
		switch err := <-errs; {
		case err == nil:
			retried++
		case errors.Is(err, store.ErrNotSkipped):
			forgotten++
		default:
			t.Fatalf("RetryReaction: %v (were the two reacting at once?)", err)
		}
	}
	if retried != 1 || forgotten != 1 {
		t.Errorf("%d retries succeeded and %d found the event forgotten, want one of each", retried, forgotten)
	}
	var rows int
	if err := f.db.QueryRow(`SELECT count(*) FROM reacted`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("reacted holds %d rows, want 1: one process's write", rows)
	}
}

// losingLeases gives every caller a lease that is lost once lost is
// closed.
type losingLeases struct{ lost chan struct{} }

func (l *losingLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	return losingLease{l.lost}, true, nil
}

type losingLease struct{ lost chan struct{} }

func (l losingLease) Lost() <-chan struct{}       { return l.lost }
func (losingLease) Release(context.Context) error { return nil }

// A reactor whose lease is lost is passed no more of the events it read:
// another process may have the lease, and reads them itself.
func TestReactStopsOnceItsLeaseIsLost(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	ctx := awaitCtx(t)
	leases := &losingLeases{lost: make(chan struct{})}
	f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, leases }, nil)
	f.migrate(t)
	positions := depositAndWait(t, f, 3)
	calls := 0
	read, done, _, err := f.another().React(ctx, "racer", 100, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		calls++
		if calls == 1 {
			close(leases.lost)
		}
		return 1, nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if read != 3 || done != 1 || calls != 1 {
		t.Errorf("React read %d events and was done with %d in %d calls, want 3, 1 and 1: none after the lease was lost", read, done, calls)
	}
	if !passed(t, f.db, "racer", positions[0]) || passed(t, f.db, "racer", positions[1]) {
		t.Error("the reactor's position is not the one event it was done with")
	}
}

// depositAndWait appends n events to account 1 and returns their
// positions once every one of them can be read: none held back by a
// transaction still running elsewhere on the server.
func depositAndWait(t *testing.T, f *fixture, n int) []uint64 {
	t.Helper()
	ctx := awaitCtx(t)
	var positions []uint64
	for i := range n {
		res, err := f.deposit.Execute(ctx, depositReq("1", int64(i+1)))
		if err != nil {
			t.Fatal(err)
		}
		positions = append(positions, res.Position)
	}
	reader := f.another()
	eventually(t, "the events can be read", func() bool {
		records, _, err := reader.ReadAfter(ctx, 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		return len(records) == n
	})
	return positions
}

// reactOne has the store react to the next event of the reactor and
// record it.
func reactOne(t *testing.T, s store.Store, reactor string) {
	t.Helper()
	_, done, _, err := s.React(awaitCtx(t), reactor, 1, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		return 1, nil, nil
	})
	if err != nil || done != 1 {
		t.Fatalf("React of one event: done with %d, %v", done, err)
	}
}

// failureOf returns the failure recorded for the reactor, if there is
// one.
func failureOf(t *testing.T, s store.Store, reactor string) (store.Failure, bool) {
	t.Helper()
	failures, err := s.Failures(awaitCtx(t))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range failures {
		if f.Name == reactor {
			return f, true
		}
	}
	return store.Failure{}, false
}

// A process that holds a reactor's lease with another reads three events
// and is still reacting when the reactor's position moves to the first
// (the other process records it, an operator skips it, or the reactor's
// partitions are seeded) and the reactor begins failing on the second.
// What it then records is refused, the position having moved, and must
// leave the failure alone: the reactor is still before the second event.
func TestAReactThatLosesLeavesTheFailureReportedMeanwhile(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	for _, mover := range []string{"react", "skip", "seed"} {
		for _, writes := range []bool{false, true} {
			t.Run(mover+"/writes="+strconv.FormatBool(writes), func(t *testing.T) {
				t.Parallel()
				ctx := awaitCtx(t)
				f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, &sharedLeases{} }, nil)
				f.migrate(t, reactedTable)
				positions := depositAndWait(t, f, 3)
				a, b := f.another(), f.another()
				reactor := "racer"
				if mover == "seed" {
					// The reactor had one partition, which is past the
					// first event; it is about to have two.
					if err := a.Seed(ctx, "racer", []string{"racer"}); err != nil {
						t.Fatal(err)
					}
					reactOne(t, a, "racer")
					reactor = "racer#0"
				}

				reading, moved := make(chan struct{}), make(chan struct{})
				type result struct {
					read, done int
					err        error
				}
				lost := make(chan result, 1)
				go func() {
					read, done, _, err := b.React(ctx, reactor, 100, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
						close(reading)
						select {
						case <-moved:
						case <-ctx.Done():
							return 0, nil, ctx.Err()
						}
						if !writes {
							return len(records), nil, nil
						}
						return len(records), func(ctx context.Context, tx *sql.Tx) error {
							_, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(records[0].Position))
							return err
						}, nil
					})
					lost <- result{read, done, err}
				}()
				select {
				case <-reading:
				case r := <-lost:
					t.Fatalf("React returned before it reacted: %+v", r)
				}

				switch mover {
				case "react":
					reactOne(t, a, reactor)
				case "skip":
					if _, err := a.ReportFailure(ctx, store.Failure{Name: reactor, Position: positions[0], Error: "unlucky"}); err != nil {
						t.Fatal(err)
					}
					if err := a.SkipReaction(ctx, "racer", reactor, positions[0], "tester"); err != nil {
						t.Fatalf("SkipReaction: %v", err)
					}
				case "seed":
					if err := a.Seed(ctx, "racer", []string{"racer#0", "racer#1"}); err != nil {
						t.Fatal(err)
					}
				}
				if !passed(t, f.db, reactor, positions[0]) || passed(t, f.db, reactor, positions[1]) {
					t.Fatal("the reactor's position did not move to the first event")
				}
				reported, err := a.ReportFailure(ctx, store.Failure{Name: reactor, Position: positions[1], Error: "boom"})
				if err != nil || reported.Position != positions[1] {
					t.Fatalf("ReportFailure on the second event: %+v, %v", reported, err)
				}

				close(moved)
				r := <-lost
				if r.err != nil || r.read != 3 || r.done != 0 {
					t.Fatalf("the React that lost read %d events, was done with %d, %v; want 3, 0 and no error", r.read, r.done, r.err)
				}
				if passed(t, f.db, reactor, positions[1]) {
					t.Error("the React that lost moved the reactor's position")
				}
				if got, ok := failureOf(t, a, reactor); !ok || got.Position != positions[1] || got.Error != "boom" {
					t.Errorf("the reactor's failure is %+v (recorded: %v), want the one on the second event kept", got, ok)
				}
				var rows int
				if err := f.db.QueryRow(`SELECT count(*) FROM reacted`).Scan(&rows); err != nil {
					t.Fatal(err)
				}
				if rows != 0 {
					t.Errorf("reacted holds %d rows, want none: the write of the React that lost rolled back", rows)
				}
			})
		}
	}
}

// A reactor under one of the store's Leases holds no lock of the
// database while it reacts, and another process that failed on the same
// event reports its failure just as the first records the event: the
// two take turns, so that the failure is not left recorded for an event
// the reactor has passed. The test holds the first's recording back, on
// the lock of the position's row, to have the report arrive in the
// middle of it.
func TestAFailureReportedWhileALeasedReactRecordsIsNotLeftBehind(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	for _, writes := range []bool{false, true} {
		t.Run("writes="+strconv.FormatBool(writes), func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, &sharedLeases{} }, nil)
			f.migrate(t, reactedTable)
			positions := depositAndWait(t, f, 2)
			a, b := f.another(), f.another()
			// The position has its row, which the test locks.
			reactOne(t, a, "racer")
			row, err := f.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = row.Rollback() }()
			if _, err := row.ExecContext(ctx, `SELECT name FROM urdr_projections WHERE name = $1 FOR UPDATE`, "racer"); err != nil {
				t.Fatal(err)
			}

			reacted := make(chan struct{})
			recorded := make(chan error, 1)
			go func() {
				_, _, _, err := b.React(ctx, "racer", 100, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
					defer close(reacted)
					if !writes {
						return len(records), nil, nil
					}
					return len(records), func(ctx context.Context, tx *sql.Tx) error {
						_, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(records[0].Position))
						return err
					}, nil
				})
				recorded <- err
			}()
			<-reacted
			// The recording waits for the row.
			select {
			case err := <-recorded:
				t.Fatalf("React recorded while the position's row was locked: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			reportedc := make(chan error, 1)
			go func() {
				_, err := a.ReportFailure(ctx, store.Failure{Name: "racer", Position: positions[1], Error: "boom"})
				reportedc <- err
			}()
			// Time for the report to be made, if nothing makes it wait.
			time.Sleep(300 * time.Millisecond)
			if err := row.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := <-recorded; err != nil {
				t.Fatalf("React: %v", err)
			}
			if err := <-reportedc; err != nil {
				t.Fatalf("ReportFailure: %v", err)
			}
			if !passed(t, f.db, "racer", positions[1]) {
				t.Fatal("the reactor has not passed the event")
			}
			if got, ok := failureOf(t, a, "racer"); ok {
				t.Errorf("the reactor is recorded as failing (%+v) on an event it has passed", got)
			}
		})
	}
}

// heldLeases never gives a lease: another process holds each one
// whenever it is asked for, as a busy reactor that releases its lease
// and takes it again at once does to one that asks every so often.
type heldLeases struct{}

func (heldLeases) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	return nil, false, nil
}

// Skipping and retrying a reaction do not wait for a lease they never
// get: after a while they go on under the database's lock.
func TestSkippingAndRetryingAReactionDoNotWaitForALeaseForever(t *testing.T) {
	if onSQLite() {
		t.Skip("the SQLite adapter takes no Leases")
	}
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixtureWith(t, func() (coord.Signal, coord.Leases) { return nil, heldLeases{} }, nil)
	f.migrate(t, reactedTable)
	positions := depositAndWait(t, f, 1)
	s := f.another()
	if _, err := s.ReportFailure(ctx, store.Failure{Name: "racer", Position: positions[0], Error: "unlucky"}); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := s.SkipReaction(ctx, "racer", "racer", positions[0], "tester"); err != nil {
		t.Fatalf("SkipReaction: %v", err)
	}
	if !passed(t, f.db, "racer", positions[0]) {
		t.Error("the reactor has not passed the event skipped")
	}
	err := s.RetryReaction(ctx, "racer", positions[0], func(_ context.Context, r store.Record) (func(context.Context, *sql.Tx) error, error) {
		return func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(r.Position))
			return err
		}, nil
	})
	if err != nil {
		t.Fatalf("RetryReaction: %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("skipping and retrying took %v, want about a second each", took)
	}
	var rows int
	if err := f.db.QueryRow(`SELECT count(*) FROM reacted`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("reacted holds %d rows, want the retry's one", rows)
	}
}
