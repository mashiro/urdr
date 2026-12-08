package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// stopOn records that the projection stopped on the event, once the event
// is the next it reads: a transaction running elsewhere on the server
// can hold the event back for a moment, and a stop on an event that is
// not the next read is not recorded.
func (e *env) stopOn(name string, position uint64, cause string) store.Failure {
	e.Helper()
	var got store.Failure
	e.eventually("the stop is recorded", func() bool {
		var err error
		got, _, err = e.s.ReportFailure(e.ctx, "", store.Failure{Name: name, Position: position, Error: cause, Stopped: true})
		if err != nil {
			e.Fatalf("ReportFailure: %v", err)
		}
		return got.Name != ""
	})
	return got
}

// pauseWhileReacting pauses a reactor, through the store that reacts,
// while it has a batch of events: once with reactions that write, once
// with none, whose position is recorded alone. The reactions it is done
// with are recorded, and it is passed no more of the events it read.
func (e *env) pauseWhileReacting(s store.Store) {
	e.Helper()
	log := positions(e.log(5))
	for _, reactor := range []string{"writes", "records"} {
		calls := 0
		read, done, _, _, err := s.React(e.ctx, reactor, reactor, 10, func(ctx context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			if calls++; calls > 1 {
				return len(rs), nil, nil
			}
			if err := s.Pause(ctx, reactor, "ops"); err != nil {
				return 0, nil, err
			}
			if reactor == "records" {
				// Nothing to write: the position is recorded alone.
				return 2, nil, nil
			}
			return 2, func(ctx context.Context, tx *sql.Tx) error {
				return see(ctx, tx, reactor, rs[0].Position, rs[1].Position)
			}, nil
		})
		if err != nil || read != 5 || done != 2 || calls != 1 {
			e.Fatalf("%s: React paused in its first reactions = read %d, done %d, %v, in %d calls; want 5 read, the 2 done recorded, and no more calls", reactor, read, done, err, calls)
		}
		if !e.reached(reactor, log[1]) || e.reached(reactor, log[2]) {
			e.Errorf("%s is not at the second event, the last it was done with", reactor)
		}
		if read, done, _, paused, err := s.React(e.ctx, reactor, reactor, 10, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			e.Errorf("%s: react was called for a paused reactor", reactor)
			return 0, nil, nil
		}); err != nil || read != 0 || done != 0 || !paused {
			e.Errorf("%s: the next React = read %d, done %d, paused %v, %v; want nothing read, and paused", reactor, read, done, paused, err)
		}
	}
	if got := e.seen("writes"); !slices.Equal(got, log[:2]) {
		e.Errorf("the reactions wrote %v, want the two events done with before the pause", got)
	}
}

var followersTests = map[string]func(*env){
	// The statements apply.Queue returns run in order in the round's
	// transaction (and before apply.Tx when present), with the position:
	// a statement that fails, in the middle of them, applies none of them,
	// nor apply.Tx, nor the position, and is returned as its Err makes it.
	"AdvanceRunsTheStatementsApplyReturnsWithThePosition": func(e *env) {
		log := positions(e.log(3))
		queueOnly := func(tag string, extra ...store.Statement) store.Apply {
			return store.Apply{
				Queue: func(_ context.Context, rs []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
					stmts := queueSee(tag, nil, positions(rs)...)
					// The extra ones in the middle.
					return slices.Concat(stmts[:1], extra, stmts[1:]), nil
				},
			}
		}
		queueAndTx := func(tag string, extra ...store.Statement) store.Apply {
			a := queueOnly(tag, extra...)
			a.Tx = func(ctx context.Context, tx *sql.Tx, _ []store.Record, _ *store.ProjectionVersion) error {
				return see(ctx, tx, tag, 0)
			}
			return a
		}
		if n, _, err := e.s.Advance(e.ctx, "ledger", 2, false, queueOnly("ledger")); err != nil || n != 2 {
			e.Fatalf("Advance = %d, %v", n, err)
		}
		if got, want := e.seen("ledger"), []uint64{log[0], log[1]}; !slices.Equal(got, want) {
			e.Errorf("applied %v, want statements' %v", got, want)
		}
		if !e.reached("ledger", log[1]) || e.reached("ledger", log[2]) {
			e.Error("the projection is not at the second event, the last it applied")
		}

		e.append("more", 0, 2)
		more := positions(e.readable(5))[3:]
		failed := errors.New("the projection failed")
		fail := func(err error) error { return fmt.Errorf("%w: %w", failed, err) }
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		for name, bad := range map[string]string{
			"a unique violation": `INSERT INTO storetest_once (id) VALUES (1)`,
			"no such table":      `INSERT INTO storetest_no_such_table (id) VALUES (1)`,
		} {
			for _, apply := range []store.Apply{
				queueOnly("bad", store.Statement{Query: bad, Fail: fail}),
				queueAndTx("bad", store.Statement{Query: bad, Fail: fail}),
			} {
				_, _, err := e.s.Advance(e.ctx, "ledger", 10, false, apply)
				if !errors.Is(err, failed) {
					e.Errorf("Advance whose statement fails on %s = %v; want the error the statement's Err makes", name, err)
				}
				if name == "a unique violation" && !e.s.IsUniqueViolation(err) {
					e.Errorf("Advance whose statement breaks a unique key = %v, want an error IsUniqueViolation tells", err)
				}
			}
		}
		if got := e.seen("bad"); len(got) != 0 {
			e.Errorf("after a statement failed, %v are kept: want none of the round's rows", got)
		}
		if e.reached("ledger", log[2]) {
			e.Error("after a statement failed the projection moved")
		}
		// The next round applies them all, Queue then Tx.
		if n, _, err := e.s.Advance(e.ctx, "ledger", 10, false, queueAndTx("again")); err != nil || n != 3 {
			e.Fatalf("Advance = %d, %v; want the 3 events left", n, err)
		}
		if got, want := e.seen("again"), []uint64{log[2], more[0], more[1], 0}; !slices.Equal(got, want) {
			e.Errorf("applied %v, want %v", got, want)
		}
		if !e.reached("ledger", more[1]) {
			e.Error("the projection is not at the last event")
		}
	},

	// Advance passes the projection its next events, in the log's order,
	// and records how far it is in the transaction of what it applied.
	"AdvanceMovesAProjectionAlongTheLog": func(e *env) {
		if n, held, err := e.s.Advance(e.ctx, "ledger", 10, false, versionless(seeRecords("ledger"))); err != nil || n != 0 || held {
			e.Fatalf("Advance on an empty log = %d, held %v, %v", n, held, err)
		}
		log := positions(e.log(5))
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Position != 0 || p.Behind != 5 || p.Oldest.IsZero() {
			e.Errorf("progress before advancing = %+v, %v; want 5 events behind, the oldest's time", p, err)
		}
		if n, _, err := e.s.Advance(e.ctx, "ledger", 2, false, versionless(seeRecords("ledger"))); err != nil || n != 2 {
			e.Fatalf("Advance(2) = %d, %v", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, log[:2]) {
			e.Fatalf("applied %v, want %v", got, log[:2])
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Position != log[1] || p.Behind != 3 {
			e.Errorf("progress = %+v, %v; want at %d, 3 behind", p, err, log[1])
		}
		if !e.reached("ledger", log[1]) || e.reached("ledger", log[2]) {
			e.Error("Reached does not say the projection passed the second event and not the third")
		}
		if _, err := e.s.Reached(e.ctx, "ledger", log[4]+1000); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("Reached a position no event has = %v, want ErrUnknownPosition", err)
		}
		// A handler that fails: nothing it wrote is kept, and the
		// projection is where it was.
		unlucky := errors.New("unlucky")
		n, _, err := e.s.Advance(e.ctx, "ledger", 2, false, store.Apply{Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if err := see(ctx, tx, "ledger", positions(rs)...); err != nil {
				return err
			}
			return unlucky
		}})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Advance = %d, %v; want the handler's error as it is", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, log[:2]) || e.reached("ledger", log[2]) {
			e.Fatalf("after a handler failed, applied = %v and the projection moved: %v", got, e.reached("ledger", log[2]))
		}
		// Another process goes on from there; another projection from the
		// beginning.
		other := e.h.Open()
		if n, _, err := other.Advance(e.ctx, "ledger", 100, false, versionless(seeRecords("ledger"))); err != nil || n != 3 {
			e.Fatalf("Advance in another process = %d, %v; want the 3 events left", n, err)
		}
		if got := e.seen("ledger"); !slices.Equal(got, log) {
			e.Errorf("applied %v, want the log's %v", got, log)
		}
		if n, _, err := e.s.Advance(e.ctx, "ledger", 100, false, versionless(seeRecords("ledger"))); err != nil || n != 0 {
			e.Errorf("Advance with nothing left = %d, %v", n, err)
		}
		if n, _, err := e.s.Advance(e.ctx, "other", 100, false, versionless(seeRecords("other"))); err != nil || n != 5 {
			e.Errorf("Advance of another projection = %d, %v; want all 5", n, err)
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Position != log[4] || p.Behind != 0 || !p.Oldest.IsZero() {
			e.Errorf("progress = %+v, %v; want it at the end, nothing behind", p, err)
		}
	},

	// A projection advanced by several processes at once applies each
	// event once: the processes take turns.
	"AdvanceIsOneProcessAtATime": func(e *env) {
		const total = 30
		log := positions(e.log(total))
		var inside, overlapped atomic.Int64
		var wg sync.WaitGroup
		for i := range 4 {
			s := e.h.Open()
			wg.Go(func() {
				for {
					n, _, err := s.Advance(e.ctx, "ledger", 1+i, false, store.Apply{Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
						if inside.Add(1) > 1 {
							overlapped.Add(1)
						}
						defer inside.Add(-1)
						time.Sleep(time.Millisecond)
						return see(ctx, tx, "ledger", positions(rs)...)
					}})
					if err != nil {
						e.Errorf("Advance: %v", err)
						return
					}
					if n == 0 {
						return
					}
				}
			})
		}
		wg.Wait()
		if got := e.seen("ledger"); !slices.Equal(got, log) {
			e.Errorf("applied %v, want each of the log's events once, in order: %v", got, log)
		}
		if n := overlapped.Load(); n > 0 {
			e.Errorf("the projection's handler ran in two processes at once %d times", n)
		}
	},

	// React passes the reactor its next events with nothing open, and
	// records what the reaction is done with, together with what it
	// writes.
	"ReactRecordsWhatTheReactionIsDoneWith": func(e *env) {
		log := positions(e.log(5))
		var calls [][]uint64
		read, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 4, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			calls = append(calls, positions(rs))
			switch len(calls) {
			case 1:
				// Done with one, with something to write.
				return 1, func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "mailer", rs[0].Position) }, nil
			case 2:
				// Done with two more, with nothing to write.
				return 2, nil, nil
			}
			return 1, func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "mailer", rs[0].Position) }, nil
		})
		if err != nil || read != 4 || done != 4 {
			e.Fatalf("React = read %d, done %d, %v; want 4 and 4", read, done, err)
		}
		want := [][]uint64{log[:4], log[1:4], log[3:4]}
		if len(calls) != 3 || !slices.Equal(calls[0], want[0]) || !slices.Equal(calls[1], want[1]) || !slices.Equal(calls[2], want[2]) {
			e.Errorf("react was passed %v, want the events it was not done with each time: %v", calls, want)
		}
		if got := e.seen("mailer"); !slices.Equal(got, []uint64{log[0], log[3]}) {
			e.Errorf("the reactions wrote %v, want the first and fourth events", got)
		}
		if !e.reached("mailer", log[3]) || e.reached("mailer", log[4]) {
			e.Error("the reactor is not at the fourth event")
		}
		if p, err := e.s.Progress(e.ctx, "mailer"); err != nil || p.Position != log[3] || p.Behind != 1 {
			e.Errorf("progress = %+v, %v; want at %d, 1 behind", p, err, log[3])
		}
		if read, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return len(rs), nil, nil
		}); err != nil || read != 1 || done != 1 {
			e.Errorf("React of the rest = read %d, done %d, %v; want 1 and 1", read, done, err)
		}
		if read, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			e.Error("react was called with nothing to read")
			return 0, nil, nil
		}); err != nil || read != 0 || done != 0 {
			e.Errorf("React with nothing left = read %d, done %d, %v", read, done, err)
		}
	},

	// A reaction that fails: what it was done with before is recorded,
	// with its write, and its error returned as it is.
	"AFailingReactionKeepsWhatWasDone": func(e *env) {
		log := positions(e.log(3))
		unlucky := errors.New("unlucky")
		read, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return 2, func(ctx context.Context, tx *sql.Tx) error {
				return see(ctx, tx, "mailer", rs[0].Position, rs[1].Position)
			}, unlucky
		})
		if !errors.Is(err, unlucky) || read != 3 || done != 2 {
			e.Fatalf("React = read %d, done %d, %v; want 3, 2 and the reaction's error", read, done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, log[:2]) || !e.reached("mailer", log[1]) || e.reached("mailer", log[2]) {
			e.Errorf("the reactions wrote %v, want the two events done with, and the reactor at the second", got)
		}
		// Failing on its first event, it records nothing.
		read, done, _, _, err = e.s.React(e.ctx, "mailer", "mailer", 10, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return 0, nil, unlucky
		})
		if !errors.Is(err, unlucky) || read != 1 || done != 0 || e.reached("mailer", log[2]) {
			e.Errorf("React = read %d, done %d, %v; want 1, 0, the error, and the reactor where it was", read, done, err)
		}
		// A write that fails records nothing of its events.
		read, done, _, _, err = e.s.React(e.ctx, "mailer", "mailer", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return 1, func(ctx context.Context, tx *sql.Tx) error {
				if err := see(ctx, tx, "mailer", rs[0].Position); err != nil {
					return err
				}
				return unlucky
			}, nil
		})
		if !errors.Is(err, unlucky) || read != 1 || done != 0 {
			e.Errorf("React whose write fails = read %d, done %d, %v; want 1, 0 and the write's error", read, done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, log[:2]) || e.reached("mailer", log[2]) {
			e.Errorf("after a write failed, the reactions' rows are %v and the reactor moved: %v", got, e.reached("mailer", log[2]))
		}
	},

	// What a reaction was done with is recorded even when its context
	// ended meanwhile, as when the process stops.
	"ReactRecordsAfterItsContextEnded": func(e *env) {
		log := positions(e.log(1))
		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		_, done, _, _, err := e.s.React(ctx, "mailer", "mailer", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			cancel()
			return 1, func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "mailer", rs[0].Position) }, nil
		})
		if err != nil || done != 1 {
			e.Fatalf("React whose context ended while it reacted = done %d, %v; want the event recorded", done, err)
		}
		if got := e.seen("mailer"); !slices.Equal(got, log) || !e.reached("mailer", log[0]) {
			e.Errorf("the reaction wrote %v and the reactor passed the event: %v", got, e.reached("mailer", log[0]))
		}
	},

	// A reactor's reactions run in one process at a time, each event's
	// once, under the adapter's own lease; other reactors are not held up.
	"AReactorReactsInOneProcessAtATime": func(e *env) {
		const total = 20
		log := positions(e.log(total))
		var inside, overlapped, reactions atomic.Int64
		var wg sync.WaitGroup
		for i, s := range e.processes(3) {
			wg.Go(func() {
				for {
					read, _, _, _, err := s.React(e.ctx, "mailer", "mailer", 1+2*i, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
						if inside.Add(1) > 1 {
							overlapped.Add(1)
						}
						defer inside.Add(-1)
						reactions.Add(int64(len(rs)))
						time.Sleep(time.Millisecond)
						return len(rs), func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "mailer", positions(rs)...) }, nil
					})
					if err != nil {
						e.Errorf("React: %v", err)
						return
					}
					if read == 0 {
						return
					}
				}
			})
		}
		wg.Wait()
		if got := e.seen("mailer"); !slices.Equal(got, log) {
			e.Errorf("the reactions wrote %v, want each of the log's events once, in order: %v", got, log)
		}
		if n := overlapped.Load(); n > 0 {
			e.Errorf("the reactor reacted in two processes at once %d times", n)
		}
		if n := reactions.Load(); n != total {
			e.Errorf("%d reactions to %d events, want each event's once", n, total)
		}
	},

	// A reaction, however long, holds back neither the appends nor the
	// log's readers nor another reactor.
	"ASlowReactionHoldsUpNothingElse": func(e *env) {
		e.log(1)
		reacting, release := make(chan struct{}), make(chan struct{})
		slow := make(chan error, 1)
		go func() {
			_, _, _, _, err := e.s.React(e.ctx, "slow", "slow", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				close(reacting)
				<-release
				return len(rs), nil, nil
			})
			slow <- err
		}()
		// The reaction ends with the test, whatever fails below.
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		select {
		case <-reacting:
		case err := <-slow:
			e.Fatalf("React returned %v before it reacted", err)
		case <-time.After(wait):
			e.Fatal("React did not react to the event")
		}
		other := e.h.Open()
		ctx, cancel := context.WithTimeout(e.ctx, wait)
		defer cancel()
		if _, err := other.Append(ctx, events("more", 0, 1), store.Inline{}); err != nil {
			e.Errorf("Append while a reaction runs: %v", err)
		}
		e.readable(2)
		passed := 0
		for passed < 2 && ctx.Err() == nil {
			_, done, _, _, err := other.React(ctx, "quick", "quick", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				return len(rs), nil, nil
			})
			if err != nil {
				e.Fatalf("React of another reactor while a reaction runs: %v", err)
			}
			passed += done
		}
		if n, _, err := other.Advance(ctx, "ledger", 10, false, versionless(none)); err != nil || n != 2 {
			e.Errorf("Advance while a reaction runs = %d, %v; want 2", n, err)
		}
		finish()
		if err := <-slow; err != nil {
			e.Fatalf("React: %v", err)
		}
	},

	// An event a projection or reactor gave up on is kept until it is
	// retried.
	"ASkippedEventIsKeptUntilRetried": func(e *env) {
		log := e.log(3)
		n, _, err := e.s.Advance(e.ctx, "ledger", 10, false, store.Apply{Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			// Gives up on the second and third.
			if err := e.s.Skip(ctx, tx, "ledger", rs[2].Position, "later"); err != nil {
				return err
			}
			return e.s.Skip(ctx, tx, "ledger", rs[1].Position, "broken")
		}})
		if err != nil || n != 3 {
			e.Fatalf("Advance = %d, %v", n, err)
		}
		skipped, err := e.s.Skipped(e.ctx, "ledger")
		if err != nil || len(skipped) != 2 || skipped[0].Position != log[1].Position || skipped[0].Error != "broken" ||
			skipped[1].Position != log[2].Position || skipped[0].RecordedAt.IsZero() {
			e.Fatalf("skipped = %+v, %v; want the second and third events, in position order", skipped, err)
		}
		if got, err := e.s.Skipped(e.ctx, "other"); err != nil || len(got) != 0 {
			e.Errorf("skipped by another = %+v, %v", got, err)
		}
		// A skip in a transaction that fails is not kept.
		unlucky := errors.New("unlucky")
		e.append("more", 0, 1)
		more := e.readable(4)[3]
		e.eventually("the event is read", func() bool {
			n, _, err := e.s.Advance(e.ctx, "ledger", 10, false, store.Apply{Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
				if err := e.s.Skip(ctx, tx, "ledger", rs[0].Position, "unlucky"); err != nil {
					return err
				}
				return unlucky
			}})
			if err != nil && !errors.Is(err, unlucky) {
				e.Fatalf("Advance: %v", err)
			}
			return n > 0 || err != nil
		})
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 2 {
			e.Errorf("skipped = %+v after a transaction that skipped failed, want the 2 as before", got)
		}

		// Retrying an event that was not skipped.
		called := false
		apply := func(ctx context.Context, tx *sql.Tx, r store.Record) error {
			called = true
			return see(ctx, tx, "retried", r.Position)
		}
		for _, p := range []uint64{log[0].Position, more.Position} {
			if err := e.s.Retry(e.ctx, "ledger", p, apply); !errors.Is(err, store.ErrNotSkipped) || called {
				e.Errorf("Retry of an event not skipped = %v (handler called: %v), want ErrNotSkipped", err, called)
			}
		}
		// A retry that fails leaves it skipped.
		err = e.s.Retry(e.ctx, "ledger", log[1].Position, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
			if err := see(ctx, tx, "retried", r.Position); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Retry = %v, want the handler's error as it is", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 2 || len(e.seen("retried")) != 0 {
			e.Errorf("after a retry failed, skipped = %+v and the handler's rows = %v; want both events and none", got, e.seen("retried"))
		}
		var retried store.Record
		if err := e.s.Retry(e.ctx, "ledger", log[1].Position, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
			retried = r
			return see(ctx, tx, "retried", r.Position)
		}); err != nil {
			e.Fatalf("Retry: %v", err)
		}
		if retried.Position != log[1].Position || retried.Stream != log[1].Stream || string(retried.Data) != string(log[1].Data) {
			e.Errorf("Retry passed %+v, want the event %+v", retried, log[1])
		}
		if got := e.seen("retried"); !slices.Equal(got, []uint64{log[1].Position}) {
			e.Errorf("the retry wrote %v", got)
		}
		if err := e.s.Retry(e.ctx, "ledger", log[1].Position, apply); !errors.Is(err, store.ErrNotSkipped) {
			e.Errorf("Retry again = %v, want ErrNotSkipped", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 1 || got[0].Position != log[2].Position {
			e.Errorf("skipped = %+v, want only the third event", got)
		}

		// An event whose stream was deleted since has nothing to apply:
		// the entry is only forgotten.
		if err := e.s.Delete(e.ctx, log[2].Stream, nil); err != nil {
			e.Fatal(err)
		}
		called = false
		if err := e.s.Retry(e.ctx, "ledger", log[2].Position, apply); err != nil || called {
			e.Errorf("Retry of a deleted stream's event = %v (handler called: %v), want it only forgotten", err, called)
		}
		if got, _ := e.s.Skipped(e.ctx, "ledger"); len(got) != 0 {
			e.Errorf("skipped = %+v, want none", got)
		}
	},

	// RetryReaction reacts again to an event a reactor gave up on, with
	// nothing open, and forgets it with what the reaction writes.
	"RetryReactionReactsAgain": func(e *env) {
		log := e.log(2)
		skip := func(r store.Record) {
			e.Helper()
			e.inTx(func(ctx context.Context, tx *sql.Tx) error { return e.s.Skip(ctx, tx, "mailer", r.Position, "down") })
		}
		skip(log[0])
		skip(log[1])
		unlucky := errors.New("unlucky")
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			return nil, unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("RetryReaction = %v, want the reaction's error as it is", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 2 {
			e.Fatalf("skipped = %+v after a retried reaction failed, want both", got)
		}
		var got store.Record
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Position, func(_ context.Context, r store.Record) (func(context.Context, *sql.Tx) error, error) {
			got = r
			return func(ctx context.Context, tx *sql.Tx) error { return see(ctx, tx, "mailer", r.Position) }, nil
		}); err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		if got.Position != log[0].Position || got.Stream != log[0].Stream {
			e.Errorf("RetryReaction passed %+v, want the event %+v", got, log[0])
		}
		if seen := e.seen("mailer"); !slices.Equal(seen, []uint64{log[0].Position}) {
			e.Errorf("the retried reaction wrote %v", seen)
		}
		// With nothing to write.
		if err := e.s.RetryReaction(e.ctx, "mailer", log[1].Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			return nil, nil
		}); err != nil {
			e.Fatalf("RetryReaction: %v", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 0 {
			e.Errorf("skipped = %+v, want none", got)
		}
		if err := e.s.RetryReaction(e.ctx, "mailer", log[0].Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			e.Error("react was called for an event not skipped")
			return nil, nil
		}); !errors.Is(err, store.ErrNotSkipped) {
			e.Errorf("RetryReaction of an event not skipped = %v, want ErrNotSkipped", err)
		}
		// A deleted stream's event is only forgotten.
		skip(log[1])
		if err := e.s.Delete(e.ctx, log[1].Stream, nil); err != nil {
			e.Fatal(err)
		}
		if err := e.s.RetryReaction(e.ctx, "mailer", log[1].Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			e.Error("react was called for a deleted stream's event")
			return nil, nil
		}); err != nil {
			e.Errorf("RetryReaction of a deleted stream's event = %v", err)
		}
		if got, _ := e.s.Skipped(e.ctx, "mailer"); len(got) != 0 {
			e.Errorf("skipped = %+v, want none", got)
		}
	},

	// Of the processes that retry a skipped event at once, one applies
	// it.
	"ConcurrentRetriesApplyOnce": func(e *env) {
		log := e.log(1)
		e.inTx(func(ctx context.Context, tx *sql.Tx) error {
			return e.s.Skip(ctx, tx, "ledger", log[0].Position, "down")
		})
		const retries = 6
		var wg sync.WaitGroup
		errs := make([]error, retries)
		for i := range retries {
			s := e.h.Open()
			wg.Go(func() {
				errs[i] = s.Retry(e.ctx, "ledger", log[0].Position, func(ctx context.Context, tx *sql.Tx, r store.Record) error {
					return see(ctx, tx, "retried", r.Position)
				})
			})
		}
		wg.Wait()
		applied := 0
		for _, err := range errs {
			switch {
			case err == nil:
				applied++
			case !errors.Is(err, store.ErrNotSkipped):
				e.Errorf("a losing Retry = %v, want ErrNotSkipped", err)
			}
		}
		if applied != 1 || len(e.seen("retried")) != 1 {
			e.Errorf("%d of %d retries applied the event, leaving %d rows; want 1 and 1", applied, retries, len(e.seen("retried")))
		}
	},

	// A failure is recorded on the event a projection fails on, until
	// the projection passes it.
	"AFailureIsRecordedUntilTheEventIsPassed": func(e *env) {
		log := e.log(2)
		first, second := log[0].Position, log[1].Position
		e.advance("p", 1, none)

		if got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: first, Error: "late", Stopped: true}); err != nil || got.Name != "" {
			e.Errorf("ReportFailure on a passed event = %+v, %v; want nothing recorded", got, err)
		}
		retrying, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: second, Error: "a", Stopped: false})
		if err != nil || retrying.Name != "p" || retrying.Position != second || retrying.Stopped || retrying.Since.IsZero() || retrying.UpdatedAt.IsZero() {
			e.Fatalf("ReportFailure = %+v, %v", retrying, err)
		}
		if stopped := e.stopOn("p", second, "b"); !stopped.Stopped || stopped.Error != "b" || !stopped.Since.Equal(retrying.Since) {
			e.Errorf("ReportFailure stopping = %+v; want stopped, since kept", stopped)
		}
		if got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: second, Error: "c", Stopped: false}); err != nil || got.Name != "" {
			e.Errorf("ReportFailure retrying = %+v, %v; want nothing recorded over a stop", got, err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 1 || !failures[0].Stopped || failures[0].Error != "b" {
			e.Errorf("failures = %+v, %v; want the stopped failure kept", failures, err)
		}

		e.advance("p", 1, none)
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after passing the event; want none", failures, err)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume = %v, want ErrNotStopped", err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 0 {
			e.Errorf("requests = %+v; want no resume recorded", rs)
		}
	},

	// A failure whose event is still ahead is kept when the projection or
	// reactor passes an earlier one.
	"AFailureAheadIsKept": func(e *env) {
		log := e.log(3)
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Position: log[1].Position, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		e.reactTo(e.s, "r", 1)
		if f, ok := e.failure("r"); !ok || f.Position != log[1].Position {
			e.Errorf("failure = %+v (recorded: %v) after passing an earlier event, want it kept", f, ok)
		}
		e.reactTo(e.s, "r", 1)
		if f, ok := e.failure("r"); ok {
			e.Errorf("failure = %+v after passing its event, want none", f)
		}
	},

	// Resume forgets a projection's stop and records who resumed it.
	"ResumeForgetsAStop": func(e *env) {
		log := e.log(1)
		if _, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: log[0].Position, Error: "retrying"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume of a projection that retries = %v, want ErrNotStopped", err)
		}
		e.stopOn("p", log[0].Position, "boom")
		if err := e.s.Resume(e.ctx, "p", "ops"); err != nil {
			e.Fatalf("Resume: %v", err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after resuming; want none", failures, err)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestResume || rs[0].Name != "p" || rs[0].Position != log[0].Position ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded || rs[0].FinishedAt.IsZero() {
			e.Errorf("requests = %+v; want the resume by ops at the event, succeeded", rs)
		}
		if err := e.s.Resume(e.ctx, "p", "ops"); !errors.Is(err, store.ErrNotStopped) {
			e.Errorf("Resume again = %v, want ErrNotStopped", err)
		}
		// The projection is where it was: it reads the event again.
		if e.reached("p", log[0].Position) {
			e.Error("resuming moved the projection past the event")
		}
	},

	// SkipFailed skips only the event a projection fails on, the next it
	// reads.
	"SkipFailedSkipsTheEventAProjectionFailsOn": func(e *env) {
		log := e.log(2)
		first, second := log[0].Position, log[1].Position

		if err := e.s.SkipFailed(e.ctx, "p", 0, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipFailed without a failure = %v, want ErrNotFailing", err)
		}
		// A stop is recorded only on the next event the projection reads.
		if got, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: second, Error: "x", Stopped: true}); err != nil || got.Name != "" {
			e.Errorf("ReportFailure stopping on a later event = %+v, %v; want nothing recorded", got, err)
		}
		stopped := e.stopOn("p", first, "w")
		// Stopping again on the event keeps when it began failing there.
		if again := e.stopOn("p", first, "x"); again.Error != "x" || !again.Since.Equal(stopped.Since) {
			e.Errorf("stopping again = %+v, want error x since %v", again, stopped.Since)
		}
		if err := e.s.SkipFailed(e.ctx, "p", second, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipFailed on another event = %v, want ErrNotFailing", err)
		}
		if rs := e.requests(store.RequestFilter{}); len(rs) != 0 {
			e.Errorf("requests = %+v; want no skip recorded", rs)
		}
		if err := e.s.SkipFailed(e.ctx, "p", 0, "ops"); err != nil {
			e.Fatal(err)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "p" || rs[0].Position != first ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded || rs[0].FinishedAt.IsZero() {
			e.Errorf("requests = %+v; want the skip by ops, succeeded", rs)
		}
		skipped, err := e.s.Skipped(e.ctx, "p")
		if err != nil || len(skipped) != 1 || skipped[0].Position != first || skipped[0].Error != "x" {
			e.Errorf("skipped = %+v, %v; want the first event with its failure's error", skipped, err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after skipping; want none", failures, err)
		}
		if !e.reached("p", first) || e.reached("p", second) {
			e.Error("the projection is not at the event skipped")
		}
		// One it retries is skipped the same way.
		if _, _, err := e.s.ReportFailure(e.ctx, "", store.Failure{Name: "p", Position: second, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipFailed(e.ctx, "p", second, "ops"); err != nil {
			e.Fatalf("SkipFailed of an event the projection retries: %v", err)
		}
		if !e.reached("p", second) {
			e.Error("the projection is not past the event it retried")
		}
	},

	// SkipReaction skips only the event a reactor partition fails on.
	"SkipReactionSkipsTheEventAPartitionFailsOn": func(e *env) {
		log := e.log(3) // the first is another partition's, before the failing one
		failing, after := log[1].Position, log[2].Position

		if err := e.s.SkipReaction(e.ctx, "r", "r#0/2", 0, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction without a failure = %v, want ErrNotFailing", err)
		}
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r#0/2", Position: failing, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", "r#0/2", after, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction on another event = %v, want ErrNotFailing", err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", "r#0/2", 0, "ops"); err != nil {
			e.Fatal(err)
		}
		skipped, err := e.s.Skipped(e.ctx, "r")
		if err != nil || len(skipped) != 1 || skipped[0].Position != failing || skipped[0].Error != "down" {
			e.Errorf("skipped = %+v, %v; want the event under the reactor's name with its error", skipped, err)
		}
		rs := e.requests(store.RequestFilter{})
		if len(rs) != 1 || rs[0].Kind != store.RequestSkipFailed || rs[0].Name != "r#0/2" || rs[0].Position != failing ||
			rs[0].Actor != "ops" || rs[0].State != store.RequestSucceeded {
			e.Errorf("requests = %+v; want the skip by ops under the partition's name", rs)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after skipping; want none", failures, err)
		}
		// The partition passed the other partition's event and the skipped one.
		if !e.reached("r#0/2", failing) || e.reached("r#0/2", after) {
			e.Error("the partition is not at the skipped event")
		}
		// A failure recorded on an event the partition passed is not skipped.
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r#0/2", Position: failing, Error: "late"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", "r#0/2", failing, "ops"); !errors.Is(err, store.ErrNotFailing) {
			e.Errorf("SkipReaction on a passed event = %v, want ErrNotFailing", err)
		}
	},

	// Seed moves a reactor onto its partitions' names from where it was,
	// and back, without reacting again.
	"SeedGoesOnFromWhereTheReactorWas": func(e *env) {
		log := positions(e.log(4))
		if err := e.s.Seed(e.ctx, "r", []string{"r"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		e.reactTo(e.s, "r", 2)
		parts := []string{"r#0/2", "r#1/2"}
		if err := e.s.Seed(e.ctx, "r", parts, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		for _, part := range parts {
			if !e.reached(part, log[1]) || e.reached(part, log[2]) {
				e.Errorf("%s is not where the reactor was, at the second event", part)
			}
		}
		// Seeding the names recorded does nothing.
		e.reactTo(e.s, "r#0/2", 2)
		e.reactTo(e.s, "r#1/2", 1)
		if err := e.s.Seed(e.ctx, "r", parts, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if !e.reached("r#0/2", log[3]) || !e.reached("r#1/2", log[2]) || e.reached("r#1/2", log[3]) {
			e.Error("seeding the names recorded moved them")
		}
		// The earlier name keeps its position, for a process still running
		// with it.
		if !e.reached("r", log[1]) || e.reached("r", log[2]) {
			e.Error("the earlier name did not keep its position")
		}
		// Back to one name: from the earliest of the partitions, since it
		// is not further on itself.
		if err := e.s.Seed(e.ctx, "r", []string{"r"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if !e.reached("r", log[2]) || e.reached("r", log[3]) {
			e.Error("the reactor is not at the earliest of its partitions' positions, the third event")
		}
	},

	// A reactor that never recorded its names is seeded from its own
	// name.
	"SeedStartsFromAReactorsOwnName": func(e *env) {
		log := positions(e.log(2))
		e.reactTo(e.s, "r", 1)
		if err := e.s.Seed(e.ctx, "r", []string{"r#0/2", "r#1/2"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		for _, part := range []string{"r#0/2", "r#1/2"} {
			if !e.reached(part, log[0]) || e.reached(part, log[1]) {
				e.Errorf("%s is not where the reactor was, at the first event", part)
			}
		}
		// A reactor that is new starts at the beginning.
		if err := e.s.Seed(e.ctx, "new", []string{"new#0/2", "new#1/2"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if e.reached("new#0/2", log[0]) {
			e.Error("a new reactor's partition does not start at the beginning")
		}
	},

	// Seeding forgets the failures of the names the reactor had.
	"SeedForgetsTheEarlierNamesFailures": func(e *env) {
		log := e.log(1)
		if err := e.s.Seed(e.ctx, "r", []string{"r"}, false); err != nil {
			e.Fatal(err)
		}
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Position: log[0].Position, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if got, ok := e.failure("r"); !ok || got.Position != log[0].Position || got.Error != "down" {
			e.Fatalf("the failure before seeding = %+v (recorded: %v), want the one reported", got, ok)
		}
		if err := e.s.Seed(e.ctx, "r", []string{"r#0/2", "r#1/2"}, false); err != nil {
			e.Fatal(err)
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after repartitioning; want none", failures, err)
		}
	},
	// A paused reactor reads nothing, under any of its names and in any
	// process, and goes on from where it was once it is resumed; the
	// requests list who paused and resumed it.
	"APausedReactorReadsNothingUntilItIsResumed": func(e *env) {
		log := positions(e.log(4))
		e.reactTo(e.s, "mailer", 1)
		other := e.h.Open()
		if paused, err := e.s.Paused(e.ctx); err != nil || len(paused) != 0 {
			e.Fatalf("Paused before any pause = %v, %v; want none", paused, err)
		}
		if err := e.s.Unpause(e.ctx, "mailer", "ops"); !errors.Is(err, store.ErrNotPaused) {
			e.Errorf("Unpause of a reactor that is not paused = %v, want ErrNotPaused", err)
		}
		if err := e.s.Pause(e.ctx, "mailer", "alice"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		if err := other.Pause(e.ctx, "mailer", "bob"); !errors.Is(err, store.ErrPaused) {
			e.Errorf("Pause of a paused reactor = %v, want ErrPaused", err)
		}
		// One that nothing is recorded for can be paused too.
		if err := other.Pause(e.ctx, "later", "alice"); err != nil {
			e.Fatalf("Pause of a reactor nothing is recorded for: %v", err)
		}
		for _, s := range []store.Store{e.s, other} {
			if paused, err := s.Paused(e.ctx); err != nil || !slices.Equal(paused, []string{"later", "mailer"}) {
				e.Errorf("Paused = %v, %v; want later and mailer", paused, err)
			}
			for _, partition := range []string{"mailer", "mailer#0/2"} {
				read, done, _, paused, err := s.React(e.ctx, "mailer", partition, 10, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
					e.Error("react was called for a paused reactor")
					return 0, nil, nil
				})
				if err != nil || read != 0 || done != 0 || !paused {
					e.Errorf("React of %s while its reactor is paused = read %d, done %d, paused %v, %v; want nothing read, and paused", partition, read, done, paused, err)
				}
			}
		}
		if !e.reached("mailer", log[0]) || e.reached("mailer", log[1]) {
			e.Error("pausing moved the reactor")
		}
		// Another reactor reacts, also one whose name begins with the
		// paused one's.
		for _, name := range []string{"sms", "mailers"} {
			if read, done, _, paused, err := e.s.React(e.ctx, name, name, 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				return len(rs), nil, nil
			}); err != nil || read != 4 || done != 4 || paused {
				e.Errorf("React of %s = read %d, done %d, paused %v, %v; want 4, 4 and not paused", name, read, done, paused, err)
			}
		}
		if err := other.Unpause(e.ctx, "mailer", "bob"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		if err := e.s.Unpause(e.ctx, "mailer", "bob"); !errors.Is(err, store.ErrNotPaused) {
			e.Errorf("Unpause again = %v, want ErrNotPaused", err)
		}
		if paused, err := e.s.Paused(e.ctx); err != nil || !slices.Equal(paused, []string{"later"}) {
			e.Errorf("Paused after resuming mailer = %v, %v; want later alone", paused, err)
		}
		var got []uint64
		read, done, _, paused, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			got = append(got, positions(rs)...)
			return len(rs), nil, nil
		})
		if err != nil || read != 3 || done != 3 || paused || !slices.Equal(got, log[1:]) {
			e.Errorf("React once resumed = read %d, done %d, paused %v, %v, of %v; want the three events after the first: %v", read, done, paused, err, got, log[1:])
		}
		rs := e.requests(store.RequestFilter{Name: "mailer"})
		if len(rs) != 2 || rs[0].Kind != store.RequestResume || rs[0].Actor != "bob" || rs[1].Kind != store.RequestPause || rs[1].Actor != "alice" {
			e.Fatalf("requests of mailer = %+v; want the resume by bob, then the pause by alice", rs)
		}
		for _, r := range rs {
			if r.Position != 0 || r.State != store.RequestSucceeded || r.FinishedAt.IsZero() {
				e.Errorf("request %+v; want it succeeded, with no position", r)
			}
		}
	},

	// A pause made while a reactor has events: the reactions it is done
	// with are recorded, with what they write, and it is passed no more
	// of the events it read.
	"APauseWhileReactingStopsTheBatch": func(e *env) {
		e.pauseWhileReacting(e.s)
	},

	// A pause another process makes while a reactor has events stops the
	// batch too, at the latest once the reacting process, which listens,
	// is told of it: by the notice, or by its own look at the database.
	"APauseInAnotherProcessStopsTheBatchOnceItIsToldOf": func(e *env) {
		log := positions(e.log(5))
		other := e.h.Open()
		l := e.listen(e.s)
		calls := 0
		read, done, _, _, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(ctx context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			if calls++; calls > 1 {
				return len(rs), nil, nil
			}
			l.drain()
			if err := other.Pause(ctx, "mailer", "ops"); err != nil {
				return 0, nil, err
			}
			l.told(coord.NoticeResumed, true)
			// Nothing to write: the position is recorded alone.
			return 2, nil, nil
		})
		if err != nil || read != 5 || done != 2 || calls != 1 {
			e.Fatalf("React paused by another process in its first reactions = read %d, done %d, %v, in %d calls; want 5 read, the 2 done recorded, and no more calls", read, done, err, calls)
		}
		if !e.reached("mailer", log[1]) || e.reached("mailer", log[2]) {
			e.Error("the reactor is not at the second event, the last it was done with")
		}
		if read, done, _, paused, err := e.s.React(e.ctx, "mailer", "mailer", 10, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			e.Error("react was called for a paused reactor")
			return 0, nil, nil
		}); err != nil || read != 0 || done != 0 || !paused {
			e.Errorf("the next React = read %d, done %d, paused %v, %v; want nothing read, and paused", read, done, paused, err)
		}
	},

	// Pausing forgets the failures recorded for the reactor's partitions,
	// and none is recorded for them while it is paused: a failure after
	// the resume counts from then.
	"PausingForgetsTheReactorsFailuresAndNoneIsRecordedMeanwhile": func(e *env) {
		log := e.log(1)
		// report records that each name fails on the event, as a
		// partition of the reactor, and returns when the last began
		// failing.
		report := func(reactor string, names ...string) time.Time {
			e.Helper()
			var since time.Time
			for _, name := range names {
				f, paused, err := e.s.ReportFailure(e.ctx, reactor, store.Failure{Name: name, Position: log[0].Position, Error: "down"})
				if err != nil || paused || f.Name != name {
					e.Fatalf("ReportFailure of %s = %+v, paused %v, %v; want it recorded", name, f, paused, err)
				}
				since = f.Since
			}
			return since
		}
		failing := func() []string {
			e.Helper()
			failures, err := e.s.Failures(e.ctx)
			if err != nil {
				e.Fatalf("Failures: %v", err)
			}
			names := make([]string, len(failures))
			for i, f := range failures {
				names[i] = f.Name
			}
			return names
		}
		// mailers is another reactor, whose name begins with mailer, and
		// ledger a projection.
		before := report("mailer", "mailer", "mailer#0/2", "mailer#1/2")
		report("mailers", "mailers")
		report("", "ledger")
		if err := e.s.Pause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailers"}) {
			e.Errorf("failures after pausing mailer = %v, want those of the ledger and of mailers alone", got)
		}
		// While it is paused, in any process and under any of its names.
		for _, s := range []store.Store{e.s, e.h.Open()} {
			for _, name := range []string{"mailer", "mailer#1/2"} {
				f, paused, err := s.ReportFailure(e.ctx, "mailer", store.Failure{Name: name, Position: log[0].Position, Error: "down"})
				if err != nil || !paused || f.Name != "" {
					e.Errorf("ReportFailure of %s while its reactor is paused = %+v, paused %v, %v; want nothing recorded, and paused", name, f, paused, err)
				}
			}
		}
		// Another reactor's failure, and a projection's, are recorded as
		// ever.
		report("mailers", "mailers")
		report("", "ledger")
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailers"}) {
			e.Errorf("failures while mailer is paused = %v, want those of the ledger and of mailers alone", got)
		}
		if err := e.s.Unpause(e.ctx, "mailer", "ops"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailers"}) {
			e.Errorf("failures after resuming mailer = %v, want those of the ledger and of mailers alone", got)
		}
		// The failure the pause forgot begins again.
		if after := report("mailer", "mailer#1/2"); !after.After(before) {
			e.Errorf("a failure after the resume began at %v, want it after the one the pause forgot began, at %v", after, before)
		}
		if got := failing(); !slices.Equal(got, []string{"ledger", "mailer#1/2", "mailers"}) {
			e.Errorf("failures after the resume = %v, want the one reported since too", got)
		}
	},

	// A pause forgets the failure, so the event a paused reactor's
	// partition was failing on is not skipped, and the partition stays
	// where it is, also after the resume.
	"ASkipOfAPausedReactorsEventIsNotFailing": func(e *env) {
		log := positions(e.log(2))
		for _, name := range []string{"r#0/2", "r#1/2"} {
			if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: name, Position: log[0], Error: "down"}); err != nil {
				e.Fatal(err)
			}
		}
		if err := e.s.Pause(e.ctx, "r", "ops"); err != nil {
			e.Fatalf("Pause: %v", err)
		}
		check := func(when string) {
			e.Helper()
			for _, s := range []store.Store{e.s, e.h.Open()} {
				for _, position := range []uint64{0, log[0]} {
					if err := s.SkipReaction(e.ctx, "r", "r#0/2", position, "ops"); !errors.Is(err, store.ErrNotFailing) {
						e.Errorf("SkipReaction(%d) %s = %v, want ErrNotFailing", position, when, err)
					}
				}
			}
			if e.reached("r#0/2", log[0]) {
				e.Errorf("the partition passed the event %s", when)
			}
			if skipped, err := e.s.Skipped(e.ctx, "r"); err != nil || len(skipped) != 0 {
				e.Errorf("skipped %s = %+v, %v; want nothing", when, skipped, err)
			}
			if rs := e.requests(store.RequestFilter{}); slices.ContainsFunc(rs, func(r store.Request) bool { return r.Kind == store.RequestSkipFailed }) {
				e.Errorf("requests %s = %+v; want no skip", when, rs)
			}
		}
		check("while its reactor is paused")
		if err := e.s.Unpause(e.ctx, "r", "ops"); err != nil {
			e.Fatalf("Unpause: %v", err)
		}
		check("after the resume, before it fails again")
		// A failure after the resume is skipped as ever.
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r#0/2", Position: log[0], Error: "down"}); err != nil {
			e.Fatal(err)
		}
		if err := e.s.SkipReaction(e.ctx, "r", "r#0/2", log[0], "ops"); err != nil {
			e.Fatalf("SkipReaction after the resume: %v", err)
		}
		if !e.reached("r#0/2", log[0]) || e.reached("r#0/2", log[1]) {
			e.Error("the partition is not at the event skipped after the resume")
		}
	},

	// A skip and a pause of its reactor take turns: the skip is recorded
	// before the pause, or it finds the failure forgotten and skips
	// nothing. A skip that read the failure before the pause does not
	// record the position of a paused reactor's partition after it.
	"ASkipAndAPauseOfItsReactorTakeTurns": func(e *env) {
		at := e.log(1)[0].Position
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Position: at, Error: "down"}); err != nil {
			e.Fatal(err)
		}
		// A transaction that has recorded the event as skipped, and has
		// not ended, holds the skip up where it records the same: after
		// it read the failure and before it records the position, or
		// before it began on a database with one writer at a time.
		tx, err := e.s.DB().BeginTx(e.ctx, nil)
		if err != nil {
			e.Fatal(err)
		}
		end := sync.OnceFunc(func() { _ = tx.Rollback() })
		defer end()
		if err := e.s.Skip(e.ctx, tx, "r", at, "held"); err != nil {
			e.Fatalf("Skip: %v", err)
		}
		skipped := make(chan error, 1)
		go func() { skipped <- e.s.SkipReaction(e.ctx, "r", "r", at, "ops") }()
		select {
		case err := <-skipped:
			e.Fatalf("SkipReaction = %v while another transaction was recording the event as skipped; want it to wait", err)
		case <-time.After(quiet):
		}
		// The pause, from another process: it waits for the skip, or
		// commits now, and the skip must then find it.
		paused := make(chan error, 1)
		go func() { paused <- e.processes(2)[1].Pause(e.ctx, "r", "ops") }()
		returned := false
		select {
		case err := <-paused:
			if err != nil {
				e.Fatalf("Pause: %v", err)
			}
			returned = true
		case <-time.After(quiet):
		}
		end()
		var serr error
		select {
		case serr = <-skipped:
		case <-time.After(wait):
			e.Fatal("SkipReaction did not return once the other transaction ended")
		}
		if !returned {
			select {
			case err := <-paused:
				if err != nil {
					e.Fatalf("Pause: %v", err)
				}
			case <-time.After(wait):
				e.Fatal("Pause did not return once the skip had")
			}
		}
		// The requests are numbered as they are recorded: which of the
		// two came first.
		requests := e.requests(store.RequestFilter{})
		id := func(kind store.RequestKind) uint64 {
			for _, r := range requests {
				if r.Kind == kind {
					return r.ID
				}
			}
			return 0
		}
		skip, pause := id(store.RequestSkipFailed), id(store.RequestPause)
		if pause == 0 {
			e.Fatal("the pause is not among the requests")
		}
		list, err := e.s.Skipped(e.ctx, "r")
		if err != nil {
			e.Fatalf("Skipped: %v", err)
		}
		switch {
		case errors.Is(serr, store.ErrNotFailing):
			// The pause was first: nothing is skipped.
			if e.reached("r", at) || len(list) != 0 || skip != 0 {
				e.Errorf("after a skip that was ErrNotFailing: reached %v, skipped %+v, the skip's request %d; want the partition where it was and nothing recorded",
					e.reached("r", at), list, skip)
			}
		case serr != nil:
			e.Fatalf("SkipReaction: %v", serr)
		case returned || skip == 0 || skip > pause:
			e.Errorf("SkipReaction skipped the event of a reactor that was paused before it recorded the skip (the pause returned while it waited: %v; requests: skip %d, pause %d); want ErrNotFailing, or the skip recorded first",
				returned, skip, pause)
		default:
			// The skip was first, and the pause waited for it.
			if !e.reached("r", at) || len(list) != 1 || list[0].Error != "down" {
				e.Errorf("after the skip: reached %v, skipped %+v; want the partition at the event, skipped with the failure's error", e.reached("r", at), list)
			}
		}
		if _, ok := e.failure("r"); ok {
			e.Error("a failure of the paused reactor is left recorded")
		}
	},

	// SeedNew starts a reactor nothing is recorded for as Seed does, and
	// leaves any other as it is: its names, its positions and its
	// failures, whatever the names it is called with.
	"SeedNewLeavesAReactorThatIsRecordedAsItIs": func(e *env) {
		log := positions(e.log(3))
		// New reactors: with newEventsOnly after the events there are,
		// and without it at the beginning.
		if err := e.s.SeedNew(e.ctx, "fresh", []string{"fresh#0/2", "fresh#1/2"}, true); err != nil {
			e.Fatalf("SeedNew: %v", err)
		}
		if err := e.s.SeedNew(e.ctx, "whole", []string{"whole"}, false); err != nil {
			e.Fatalf("SeedNew: %v", err)
		}
		for _, name := range []string{"fresh#0/2", "fresh#1/2"} {
			if p, err := e.s.Progress(e.ctx, name); err != nil || p.Position != log[2] || p.Behind != 0 {
				e.Errorf("progress of %s = %+v, %v; want it at the last event, %d, with none behind", name, p, err, log[2])
			}
		}
		// Its names are recorded: it is no longer new, to Seed either.
		if err := e.s.Seed(e.ctx, "whole", []string{"whole"}, true); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if p, err := e.s.Progress(e.ctx, "whole"); err != nil || p.Position != 0 || p.Behind != 3 {
			e.Errorf("progress of whole = %+v, %v; want it at the beginning, 3 behind", p, err)
		}

		// A reactor that runs under its own name and fails on an event,
		// and one that has a position and no names recorded.
		if err := e.s.Seed(e.ctx, "r", []string{"r"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		e.reactTo(e.s, "r", 2)
		if _, _, err := e.s.ReportFailure(e.ctx, "r", store.Failure{Name: "r", Position: log[2], Error: "down"}); err != nil {
			e.Fatal(err)
		}
		e.reactTo(e.s, "old", 1)
		parts := func(reactor string) []string { return []string{reactor + "#0/2", reactor + "#1/2"} }
		for _, reactor := range []string{"r", "old"} {
			for _, newEventsOnly := range []bool{true, false} {
				if err := e.s.SeedNew(e.ctx, reactor, parts(reactor), newEventsOnly); err != nil {
					e.Fatalf("SeedNew of %s: %v", reactor, err)
				}
			}
			for _, part := range parts(reactor) {
				if p, err := e.s.Progress(e.ctx, part); err != nil || p.Position != 0 {
					e.Errorf("progress of %s = %+v, %v after SeedNew; want no position under a name the reactor does not run with", part, p, err)
				}
			}
		}
		if !e.reached("r", log[1]) || e.reached("r", log[2]) || !e.reached("old", log[0]) || e.reached("old", log[1]) {
			e.Error("SeedNew moved a reactor that had a position")
		}
		if got, ok := e.failure("r"); !ok || got.Position != log[2] || got.Error != "down" {
			e.Errorf("the failure after SeedNew = %+v (recorded: %v), want the one the running reactor reported", got, ok)
		}
		// The names recorded are the ones it runs with still: Seed moves
		// it onto the others, from where it is, and forgets the failure.
		for reactor, at := range map[string]int{"r": 1, "old": 0} {
			if err := e.s.Seed(e.ctx, reactor, parts(reactor), true); err != nil {
				e.Fatalf("Seed of %s: %v", reactor, err)
			}
			for _, part := range parts(reactor) {
				if !e.reached(part, log[at]) || e.reached(part, log[at+1]) {
					e.Errorf("%s is not where the reactor was when Seed moved it, at the event at %d", part, log[at])
				}
			}
		}
		if failures, err := e.s.Failures(e.ctx); err != nil || len(failures) != 0 {
			e.Errorf("failures = %+v, %v after Seed moved the reactor; want none", failures, err)
		}
	},

	// With newEventsOnly, Seed starts a reactor nothing is recorded for
	// after the events there are, and leaves any other where it is.
	"SeedStartsANewReactorAtTheNewEvents": func(e *env) {
		// On an empty log there is nothing to start after.
		if err := e.s.Seed(e.ctx, "early", []string{"early"}, true); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		log := positions(e.log(3))
		// A reactor that has a position, and one that has names, are not
		// new.
		e.reactTo(e.s, "old", 1)
		if err := e.s.Seed(e.ctx, "named", []string{"named"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		for reactor, names := range map[string][]string{
			"fresh": {"fresh"},
			"parts": {"parts#0/2", "parts#1/2"},
			"old":   {"old#0/2", "old#1/2"},
			"named": {"named#0/2", "named#1/2"},
		} {
			if err := e.s.Seed(e.ctx, reactor, names, true); err != nil {
				e.Fatalf("Seed of %s: %v", reactor, err)
			}
		}
		for _, name := range []string{"fresh", "parts#0/2", "parts#1/2"} {
			if p, err := e.s.Progress(e.ctx, name); err != nil || p.Position != log[2] || p.Behind != 0 {
				e.Errorf("progress of %s = %+v, %v; want it at the last event, %d, with none behind", name, p, err, log[2])
			}
		}
		for _, name := range []string{"old#0/2", "old#1/2"} {
			if !e.reached(name, log[0]) || e.reached(name, log[1]) {
				e.Errorf("%s is not where the reactor was, at the first event", name)
			}
		}
		for _, name := range []string{"early", "named#0/2", "named#1/2"} {
			if p, err := e.s.Progress(e.ctx, name); err != nil || p.Position != 0 || p.Behind != 3 {
				e.Errorf("progress of %s = %+v, %v; want it at the beginning, 3 behind", name, p, err)
			}
		}
		// The first to seed decided: seeding again, with or without it,
		// changes nothing.
		if err := e.s.Seed(e.ctx, "fresh", []string{"fresh"}, false); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if err := e.s.Seed(e.ctx, "early", []string{"early"}, true); err != nil {
			e.Fatalf("Seed: %v", err)
		}
		if !e.reached("fresh", log[2]) || e.reached("early", log[0]) {
			e.Error("seeding again moved a reactor")
		}
		// The events appended from then on are reacted to.
		e.append("new", 0, 2)
		after := positions(e.readable(5))[3:]
		var got []uint64
		e.eventually("the new reactor reacts to the new events", func() bool {
			_, _, _, _, err := e.s.React(e.ctx, "fresh", "fresh", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				got = append(got, positions(rs)...)
				return len(rs), nil, nil
			})
			if err != nil {
				e.Fatalf("React: %v", err)
			}
			return len(got) >= 2
		})
		if !slices.Equal(got, after) {
			e.Errorf("the new reactor reacted to %v, want the events appended after it was seeded: %v", got, after)
		}
	},

	// An event whose transaction is open when a new reactor is seeded
	// with newEventsOnly is after where the reactor starts: it is
	// reacted to once it commits.
	"AnEventCommittedAfterANewReactorIsSeededIsReactedTo": func(e *env) {
		e.log(2)
		other := e.h.Open()
		entered, release := make(chan struct{}), make(chan struct{})
		late := make(chan error, 1)
		go func() {
			_, err := e.s.Append(e.ctx, events("late", 0, 1), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
				close(entered)
				<-release
				return nil
			}})
			late <- err
		}()
		select {
		case <-entered:
		case err := <-late:
			e.Fatalf("Append returned %v before its inline handler ran", err)
		case <-time.After(wait):
			e.Fatal("Append did not call its inline handler")
		}
		// The open append ends with the test, whatever fails below.
		open := sync.OnceFunc(func() { close(release) })
		defer open()
		// An adapter whose database has one writer at a time makes Seed
		// wait for the append; the others seed now. A Seed that has not
		// returned after a while may be either: only one that returned
		// while the append was open is known to be before it.
		seeded := make(chan error, 1)
		go func() { seeded <- other.Seed(e.ctx, "fresh", []string{"fresh"}, true) }()
		before := false
		select {
		case err := <-seeded:
			if err != nil {
				e.Fatalf("Seed: %v", err)
			}
			before = true
		case <-time.After(quiet):
		}
		open()
		if err := <-late; err != nil {
			e.Fatalf("Append: %v", err)
		}
		if !before {
			if err := <-seeded; err != nil {
				e.Fatalf("Seed: %v", err)
			}
		}
		log := positions(e.readable(3))
		var got []uint64
		react := func() {
			e.Helper()
			_, _, _, _, err := e.s.React(e.ctx, "fresh", "fresh", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				got = append(got, positions(rs)...)
				return len(rs), nil, nil
			})
			if err != nil {
				e.Fatalf("React: %v", err)
			}
		}
		// Where the reactor starts says which came first: at the last
		// event before the append, whose event is then new, or at the
		// append's, which was there when it was seeded. Seeded while the
		// append was open, it is the first.
		p, err := e.s.Progress(e.ctx, "fresh")
		if err != nil {
			e.Fatalf("Progress: %v", err)
		}
		last := log[len(log)-1]
		switch {
		case p.Position == last && !before:
			// Seeded after the append committed: its event is not new.
			if react(); len(got) != 0 {
				e.Errorf("a reactor seeded after every event reacted to %v", got)
			}
			return
		case p.Position != log[len(log)-2]:
			e.Fatalf("the new reactor starts after the event at %d (seeded while the append was open: %v); want it after the last event that had committed, at %d", p.Position, before, log[len(log)-2])
		}
		e.eventually("the new reactor reacts to the late event", func() bool {
			react()
			return len(got) > 0
		})
		if !slices.Equal(got, []uint64{last}) {
			e.Errorf("the new reactor reacted to %v, want the event that committed after it was seeded alone: %d", got, last)
		}
	},
}
