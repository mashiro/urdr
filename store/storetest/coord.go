package storetest

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store"
)

// These tests replace the adapter's Signal and Leases with ones that
// fail in each way coord's contract allows: what is stored must come out
// the same, only later or with work done twice.

// coordinated returns a way to open the database with the Signal and
// Leases, or skips the test when the adapter takes none.
func (e *env) coordinated(signal coord.Signal, leases coord.Leases) func() store.Store {
	e.Helper()
	if e.db.OpenWith == nil {
		e.Skip("the adapter takes no Signal and no Leases (Database.OpenWith)")
	}
	return func() store.Store { return e.db.OpenWith(signal, leases) }
}

// reactAll has the store react to every event the reactor can read,
// recording each under the tag, and returns how many reactions it ran.
func reactAll(ctx context.Context, s store.Store, reactor string, limit int) (reactions int, err error) {
	for {
		read, _, _, err := s.React(ctx, reactor, limit, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			reactions += len(rs)
			return len(rs), func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, reactor, positions(rs)...) }, nil
		})
		if err != nil || read == 0 {
			return reactions, err
		}
	}
}

var coordTests = map[string]func(*env){
	// With a Signal that loses every notice, or fails, a process still
	// learns what another did, by looking at the database: later.
	"ASignalThatLosesEveryNoticeOnlyDelays": func(e *env) {
		lost, down := &coordtest.LostSignal{}, &coordtest.DownSignal{}
		for i, c := range []struct {
			name      string
			signal    coord.Signal
			published *atomic.Int64
		}{{"lost", lost, &lost.Published}, {"down", down, &down.Published}} {
			open := e.coordinated(c.signal, nil)
			listening, writing := open(), open()
			l := e.listen(listening)
			if _, err := writing.Append(e.ctx, events(c.name, 0, 1), none); err != nil {
				e.Fatalf("%s: Append: %v", c.name, err)
			}
			l.told(coord.NoticeEvents, true)
			// The event is there to read, and a projection in the
			// listening process applies it.
			applied := 0
			e.eventually("the projection reads the event", func() bool {
				n, _, err := listening.Advance(e.ctx, "ledger-"+c.name, 100, none)
				if err != nil {
					e.Fatalf("%s: Advance: %v", c.name, err)
				}
				applied += n
				return applied > 0
			})
			// Earlier than what is scheduled already: a scheduler waits
			// for the earliest command, and is told of no later one.
			if err := writing.Schedule(e.ctx, command(c.name, time.Now().Add(time.Hour-time.Duration(i)*time.Minute))); err != nil {
				e.Fatalf("%s: Schedule: %v", c.name, err)
			}
			l.told(coord.NoticeScheduled, true)
			if _, err := writing.Request(e.ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
				e.Fatalf("%s: Request: %v", c.name, err)
			}
			l.told(coord.NoticeRequested, true)
			e.eventually("the store publishes to the Signal", func() bool { return c.published.Load() > 0 })
		}
	},

	// With Leases that give every process the lease, the processes all
	// react at once, and the database records each event once.
	"ProcessesThatAllHoldALeaseRecordOnce": func(e *env) {
		leases := &coordtest.SharedLeases{}
		open := e.coordinated(nil, leases)
		const total = 30
		log := positions(e.log(total))
		var wg sync.WaitGroup
		var reactions atomic.Int64
		for i := range 3 {
			s := open()
			wg.Go(func() {
				n, err := reactAll(e.ctx, s, "mailer", 1+3*i)
				if err != nil {
					e.Errorf("React: %v", err)
				}
				reactions.Add(int64(n))
			})
		}
		wg.Wait()
		// Whatever a process that lost a race left to read.
		n, err := reactAll(e.ctx, open(), "mailer", 100)
		if err != nil {
			e.Fatalf("React: %v", err)
		}
		reactions.Add(int64(n))
		if got := e.seen("mailer"); !slices.Equal(got, log) {
			e.Errorf("the reactions recorded %v, want each of the log's events once, in order: %v", got, log)
		}
		if leases.Granted.Load() == 0 {
			e.Error("no lease was asked for: the stores did not use the Leases")
		}
		e.Logf("%d reactions to %d events by processes that all held the lease", reactions.Load(), total)
	},

	// While the Leases fail, the store takes its database's locks, and
	// the reactors go on, one process at a time.
	"LeasesThatFailLeaveTheDatabasesLocks": func(e *env) {
		leases := &coordtest.DownLeases{}
		open := e.coordinated(nil, leases)
		const total = 12
		log := positions(e.log(total))
		var wg sync.WaitGroup
		var reactions atomic.Int64
		for range 2 {
			s := open()
			wg.Go(func() {
				n, err := reactAll(e.ctx, s, "mailer", 2)
				if err != nil {
					e.Errorf("React: %v", err)
				}
				reactions.Add(int64(n))
			})
		}
		wg.Wait()
		if got := e.seen("mailer"); !slices.Equal(got, log) {
			e.Errorf("the reactions recorded %v, want each of the log's events once, in order: %v", got, log)
		}
		if n := reactions.Load(); n != total {
			e.Errorf("%d reactions to %d events, want each once under the database's locks", n, total)
		}
		if leases.Asked.Load() == 0 {
			e.Error("no lease was asked for: the stores did not use the Leases")
		}
	},

	// Two processes that both hold a reactor's lease read the same events
	// and react to them at the same time; one records the position, with
	// what its reactions write, and the other's writes are rolled back.
	"ReactRecordsOnceWhenTwoProcessesHoldTheLease": func(e *env) {
		open := e.coordinated(nil, &coordtest.SharedLeases{})
		const total = 3
		log := positions(e.log(total))
		for _, writes := range []bool{true, false} {
			reactor := "racer-" + strconv.FormatBool(writes)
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
				return len(records), func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, reactor, positions(records)...) }, nil
			}
			type result struct {
				read, done int
				err        error
			}
			results := make(chan result, 2)
			for _, s := range []store.Store{open(), open()} {
				go func() {
					read, done, _, err := s.React(e.ctx, reactor, 100, react)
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
					e.Fatalf("React: %v (were the two reacting at once?)", r.err)
				}
				if r.read != total {
					e.Errorf("React read %d events, want %d", r.read, total)
				}
				recorded += r.done
			}
			if recorded != total {
				e.Errorf("the two recorded %d events between them, want %d: one of them all, the other none", recorded, total)
			}
			want := []uint64(nil)
			if writes {
				want = log
			}
			if got := e.seen(reactor); !slices.Equal(got, want) {
				e.Errorf("the reactions wrote %v, want %v: one process's writes", got, want)
			}
			if !e.reached(reactor, log[total-1]) {
				e.Error("the reactor has not passed the last event")
			}
		}
	},

	// Two processes that both hold a reactor's lease retry the same
	// skipped event at the same time; one forgets it, with what its
	// reaction writes, and the other finds it forgotten.
	"RetryReactionWritesOnceWhenTwoProcessesHoldTheLease": func(e *env) {
		open := e.coordinated(nil, &coordtest.SharedLeases{})
		log := positions(e.log(1))
		a, b := open(), open()
		e.inTx(func(ctx context.Context, tx *sql.Tx) error { return a.Skip(ctx, tx, "racer", log[0], "unlucky") })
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
			return func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "racer", r.Position) }, nil
		}
		errs := make(chan error, 2)
		for _, s := range []store.Store{a, b} {
			go func() { errs <- s.RetryReaction(e.ctx, "racer", log[0], react) }()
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
				e.Fatalf("RetryReaction: %v (were the two reacting at once?)", err)
			}
		}
		if retried != 1 || forgotten != 1 {
			e.Errorf("%d retries succeeded and %d found the event forgotten, want one of each", retried, forgotten)
		}
		if got := e.seen("racer"); len(got) != 1 {
			e.Errorf("the retried reactions wrote %v, want one process's write", got)
		}
	},

	// A reactor whose lease is lost is passed no more of the events it
	// read: another process may have the lease, and reads them itself.
	"ReactStopsOnceItsLeaseIsLost": func(e *env) {
		leases := coordtest.NewRevokedLeases()
		open := e.coordinated(nil, leases)
		log := positions(e.log(3))
		calls := 0
		read, done, _, err := open().React(e.ctx, "racer", 100, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			calls++
			if calls == 1 {
				leases.Revoke()
			}
			return 1, nil, nil
		})
		if err != nil {
			e.Fatal(err)
		}
		if read != 3 || done != 1 || calls != 1 {
			e.Errorf("React read %d events and was done with %d in %d calls, want 3, 1 and 1: none after the lease was lost", read, done, calls)
		}
		if !e.reached("racer", log[0]) || e.reached("racer", log[1]) {
			e.Error("the reactor's position is not the one event it was done with")
		}
	},

	// A process that holds a reactor's lease with another reads three
	// events and is still reacting when the reactor's position moves to
	// the first (the other process records it, an operator skips it, or
	// the reactor's partitions are seeded) and the reactor begins failing
	// on the second. What it then records is refused, the position having
	// moved, and must leave the failure alone: the reactor is still
	// before the second event.
	"AReactThatLosesLeavesTheFailureReportedMeanwhile": func(e *env) {
		open := e.coordinated(nil, &coordtest.SharedLeases{})
		log := positions(e.log(3))
		for _, mover := range []string{"react", "skip", "seed"} {
			for _, writes := range []bool{false, true} {
				// Each case has a reactor of its own on the test's
				// database.
				name := mover + "-" + strconv.FormatBool(writes)
				a, b := open(), open()
				reactor := name
				if mover == "seed" {
					// The reactor had one partition, which is past the
					// first event; it is about to have two.
					if err := a.Seed(e.ctx, name, []string{name}); err != nil {
						e.Fatal(err)
					}
					e.reactTo(a, name, 1)
					reactor = name + "#0"
				}

				reading, moved := make(chan struct{}), make(chan struct{})
				type result struct {
					read, done int
					err        error
				}
				lost := make(chan result, 1)
				go func() {
					read, done, _, err := b.React(e.ctx, reactor, 100, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
						close(reading)
						select {
						case <-moved:
						case <-ctx.Done():
							return 0, nil, ctx.Err()
						}
						if !writes {
							return len(records), nil, nil
						}
						return len(records), func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, name, records[0].Position) }, nil
					})
					lost <- result{read, done, err}
				}()
				select {
				case <-reading:
				case r := <-lost:
					e.Fatalf("%s: React returned before it reacted: %+v", name, r)
				}

				switch mover {
				case "react":
					e.reactTo(a, reactor, 1)
				case "skip":
					if _, err := a.ReportFailure(e.ctx, store.Failure{Name: reactor, Position: log[0], Error: "unlucky"}); err != nil {
						e.Fatal(err)
					}
					if err := a.SkipReaction(e.ctx, name, reactor, log[0], "tester"); err != nil {
						e.Fatalf("%s: SkipReaction: %v", name, err)
					}
				case "seed":
					if err := a.Seed(e.ctx, name, []string{name + "#0", name + "#1"}); err != nil {
						e.Fatal(err)
					}
				}
				if !e.reached(reactor, log[0]) || e.reached(reactor, log[1]) {
					e.Fatalf("%s: the reactor's position did not move to the first event", name)
				}
				reported, err := a.ReportFailure(e.ctx, store.Failure{Name: reactor, Position: log[1], Error: "boom"})
				if err != nil || reported.Position != log[1] {
					e.Fatalf("%s: ReportFailure on the second event: %+v, %v", name, reported, err)
				}

				close(moved)
				r := <-lost
				if r.err != nil || r.read != 3 || r.done != 0 {
					e.Fatalf("%s: the React that lost read %d events, was done with %d, %v; want 3, 0 and no error", name, r.read, r.done, r.err)
				}
				if e.reached(reactor, log[1]) {
					e.Errorf("%s: the React that lost moved the reactor's position", name)
				}
				if got, ok := e.failure(reactor); !ok || got.Position != log[1] || got.Error != "boom" {
					e.Errorf("%s: the reactor's failure is %+v (recorded: %v), want the one on the second event kept", name, got, ok)
				}
				if got := e.seen(name); len(got) != 0 {
					e.Errorf("%s: the React that lost wrote %v, want its write rolled back", name, got)
				}
			}
		}
	},

	// Skipping and retrying a reaction do not wait for a lease they never
	// get: after a while they go on under the database's lock.
	"SkippingAndRetryingAReactionDoNotWaitForALeaseForever": func(e *env) {
		open := e.coordinated(nil, coordtest.HeldLeases{})
		log := positions(e.log(1))
		s := open()
		if _, err := s.ReportFailure(e.ctx, store.Failure{Name: "racer", Position: log[0], Error: "unlucky"}); err != nil {
			e.Fatal(err)
		}
		start := time.Now()
		if err := s.SkipReaction(e.ctx, "racer", "racer", log[0], "tester"); err != nil {
			e.Fatalf("SkipReaction: %v", err)
		}
		if !e.reached("racer", log[0]) {
			e.Error("the reactor has not passed the event skipped")
		}
		err := s.RetryReaction(e.ctx, "racer", log[0], func(_ context.Context, r store.Record) (func(context.Context, *sql.Tx) error, error) {
			return func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "racer", r.Position) }, nil
		})
		if err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		if took := time.Since(start); took > 10*time.Second {
			e.Errorf("skipping and retrying took %v, want about a second each", took)
		}
		if got := e.seen("racer"); len(got) != 1 {
			e.Errorf("the retried reaction wrote %v, want its one row", got)
		}
	},
}
