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

	"github.com/mashiro/urdr/store"
)

// The projection the tests rebuild has one table, which its reset drops
// and creates: a row for each event, with the generation of the build
// that applied it.
var ledgerTables = []string{"storetest_ledger"}

// resetLedger empties the ledger and, with a version, records it.
func resetLedger(s store.Store, v *store.ProjectionVersion) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		for _, stmt := range []string{
			`DROP TABLE IF EXISTS storetest_ledger`,
			`CREATE TABLE storetest_ledger (position BIGINT PRIMARY KEY, generation BIGINT NOT NULL)`,
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if v == nil {
			return nil
		}
		return s.SetProjectionVersion(ctx, tx, "ledger", *v)
	}
}

func fillLedger(generation int) func(context.Context, *sql.Tx, []store.Record) error {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		for _, r := range records {
			if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO storetest_ledger (position, generation) VALUES (%d, %d)`, r.Position, generation)); err != nil {
				return err
			}
		}
		return nil
	}
}

// ledgerVersion returns the version recorded for the ledger.
func (e *env) ledgerVersion() (v store.ProjectionVersion, ok bool) {
	e.Helper()
	e.inTx(func(ctx context.Context, tx *sql.Tx) error {
		var err error
		v, ok, err = e.s.ProjectionVersion(ctx, tx, "ledger")
		return err
	})
	return v, ok
}

var rebuildTests = map[string]func(*env){
	// The version of a projection's tables is recorded in the
	// transaction that makes them.
	"TheProjectionsVersionIsRecordedInItsTransaction": func(e *env) {
		if v, ok := e.ledgerVersion(); ok {
			e.Fatalf("version of a projection never recorded = %+v", v)
		}
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx *sql.Tx) error {
			if err := e.s.SetProjectionVersion(ctx, tx, "ledger", store.ProjectionVersion{Version: 1, Digest: "one"}); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Migrate = %v", err)
		}
		if v, ok := e.ledgerVersion(); ok {
			e.Fatalf("version recorded in a transaction that failed = %+v", v)
		}
		for _, v := range []store.ProjectionVersion{{Version: 1, Digest: "one"}, {Version: 3, Digest: ""}} {
			e.inTx(func(ctx context.Context, tx *sql.Tx) error {
				if err := e.s.SetProjectionVersion(ctx, tx, "ledger", v); err != nil {
					return err
				}
				// Read in the transaction that set it.
				got, ok, err := e.s.ProjectionVersion(ctx, tx, "ledger")
				if err == nil && (!ok || got != v) {
					err = fmt.Errorf("version in its transaction = %+v, %v; want %+v", got, ok, v)
				}
				return err
			})
			if got, ok := e.ledgerVersion(); !ok || got != v {
				e.Errorf("version = %+v, %v; want %+v", got, ok, v)
			}
		}
		e.inTx(func(ctx context.Context, tx *sql.Tx) error {
			if _, ok, err := e.s.ProjectionVersion(ctx, tx, "other"); err != nil || ok {
				return fmt.Errorf("version of another projection = %v, %v", ok, err)
			}
			return nil
		})
	},

	// Advance passes a projection that asks for it the version of its
	// tables with the events, as ProjectionVersion returns it in the
	// round's transaction: none before one is recorded, and never to a
	// projection that does not ask.
	"AdvancePassesTheVersionOfTheTables": func(e *env) {
		log := positions(e.log(4))
		// round is one round of one event, and what it was passed.
		round := func(versioned bool) (passed *store.ProjectionVersion, position uint64) {
			e.Helper()
			n, _, err := e.s.Advance(e.ctx, "ledger", 1, versioned, func(ctx context.Context, tx *sql.Tx, rs []store.Record, v *store.ProjectionVersion) ([]store.Statement, error) {
				passed, position = v, rs[0].Position
				if !versioned {
					return nil, nil
				}
				recorded, ok, err := e.s.ProjectionVersion(ctx, tx, "ledger")
				if err == nil && (ok != (v != nil) || ok && recorded != *v) {
					err = fmt.Errorf("the round was passed the version %+v, and ProjectionVersion returns %+v, %v in its transaction", v, recorded, ok)
				}
				return nil, err
			})
			if err != nil || n != 1 {
				e.Fatalf("Advance = %d, %v", n, err)
			}
			return passed, position
		}
		if v, _ := round(true); v != nil {
			e.Errorf("the version passed with none recorded = %+v, want nil", *v)
		}
		one := store.ProjectionVersion{Version: 3, Digest: "abc"}
		e.inTx(func(ctx context.Context, tx *sql.Tx) error { return e.s.SetProjectionVersion(ctx, tx, "ledger", one) })
		if v, at := round(true); v == nil || *v != one || at != log[1] {
			e.Errorf("the round at %d was passed the version %+v, want %+v at %d", at, v, one, log[1])
		}
		if v, _ := round(false); v != nil {
			e.Errorf("the version passed to a projection that did not ask = %+v, want nil", *v)
		}
		// Another projection's version is not this one's.
		n, _, err := e.s.Advance(e.ctx, "other", 10, true, func(_ context.Context, _ *sql.Tx, _ []store.Record, v *store.ProjectionVersion) ([]store.Statement, error) {
			if v != nil {
				return nil, fmt.Errorf("another projection was passed the version %+v", *v)
			}
			return nil, nil
		})
		if err != nil || n != 4 {
			e.Errorf("Advance of another projection = %d, %v", n, err)
		}
		// A reset records another version: the next round is passed it,
		// with the first event.
		two := store.ProjectionVersion{Version: 4, Digest: "def"}
		if err := e.s.Reset(e.ctx, "ledger", ledgerTables, resetLedger(e.s, &two)); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if v, at := round(true); v == nil || *v != two || at != log[0] {
			e.Errorf("after a reset the round at %d was passed the version %+v, want %+v at %d", at, v, two, log[0])
		}
	},

	// The version a round is passed is the one its transaction sees,
	// also while other processes reset the projection: a round reads it
	// once it is the only one working on the projection.
	"ARoundIsPassedTheVersionItsTransactionSees": func(e *env) {
		const resets = 12
		e.log(6)
		record := func(s store.Store, version int64) func(context.Context, *sql.Tx) error {
			return func(ctx context.Context, tx *sql.Tx) error {
				return s.SetProjectionVersion(ctx, tx, "ledger", store.ProjectionVersion{Version: version, Digest: fmt.Sprint(version)})
			}
		}
		if err := e.s.Reset(e.ctx, "ledger", nil, record(e.s, 1)); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		stores := e.processes(4)
		var wg sync.WaitGroup
		var done atomic.Bool
		var rounds atomic.Int64
		wg.Go(func() {
			defer done.Store(true)
			for v := int64(2); v <= resets; v++ {
				if err := stores[0].Reset(e.ctx, "ledger", nil, record(stores[0], v)); err != nil {
					e.Errorf("Reset: %v", err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		})
		for _, s := range stores[1:] {
			wg.Go(func() {
				for {
					last := done.Load()
					n, _, err := s.Advance(e.ctx, "ledger", 2, true, func(ctx context.Context, tx *sql.Tx, _ []store.Record, v *store.ProjectionVersion) ([]store.Statement, error) {
						rounds.Add(1)
						recorded, ok, err := s.ProjectionVersion(ctx, tx, "ledger")
						if err == nil && (!ok || v == nil || recorded != *v) {
							err = fmt.Errorf("the round was passed the version %+v, and ProjectionVersion returns %+v, %v in its transaction", v, recorded, ok)
						}
						return nil, err
					})
					if err != nil {
						e.Errorf("Advance: %v", err)
						return
					}
					if n == 0 && last {
						return
					}
				}
			})
		}
		wg.Wait()
		if rounds.Load() == 0 {
			e.Error("no round applied an event")
		}
		if v, _ := e.ledgerVersion(); v.Version != resets {
			e.Errorf("version = %+v, want %d", v, resets)
		}
	},

	// Reset empties the projection's tables and starts it over, with the
	// events it skipped and its failure forgotten.
	"ResetStartsTheProjectionOver": func(e *env) {
		log := e.log(3)
		if err := e.s.Reset(e.ctx, "ledger", ledgerTables, resetLedger(e.s, &store.ProjectionVersion{Version: 1})); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		n, _, err := e.s.Advance(e.ctx, "ledger", 2, false, func(ctx context.Context, tx *sql.Tx, rs []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
			if err := e.s.Skip(ctx, tx, "ledger", rs[1].Position, "broken"); err != nil {
				return nil, err
			}
			return nil, fillLedger(1)(ctx, tx, rs[:1])
		})
		if err != nil || n != 2 {
			e.Fatalf("Advance = %d, %v", n, err)
		}
		e.stopOn("ledger", log[2].Position, "boom")
		// A reset that fails changes nothing.
		unlucky := errors.New("unlucky")
		if err := e.s.Reset(e.ctx, "ledger", ledgerTables, func(ctx context.Context, tx *sql.Tx) error {
			if err := resetLedger(e.s, &store.ProjectionVersion{Version: 2})(ctx, tx); err != nil {
				return err
			}
			return unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("Reset = %v, want the reset's error", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger`); n != 1 || !e.reached("ledger", log[1].Position) {
			e.Fatalf("after a reset failed the ledger has %d rows and the projection moved: %v", n, !e.reached("ledger", log[1].Position))
		}
		if v, _ := e.ledgerVersion(); v.Version != 1 {
			e.Fatalf("after a reset failed the version is %+v, want 1", v)
		}

		if err := e.s.Reset(e.ctx, "ledger", ledgerTables, resetLedger(e.s, &store.ProjectionVersion{Version: 2})); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger`); n != 0 {
			e.Errorf("the reset ledger has %d rows", n)
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.Position != 0 || p.Behind != 3 {
			e.Errorf("progress = %+v, %v; want it started over", p, err)
		}
		if skipped, err := e.s.Skipped(e.ctx, "ledger"); err != nil || len(skipped) != 0 {
			e.Errorf("skipped = %+v, %v after a reset; want none", skipped, err)
		}
		if f, ok := e.failure("ledger"); ok {
			e.Errorf("failure = %+v after a reset; want none", f)
		}
		if v, _ := e.ledgerVersion(); v.Version != 2 {
			e.Errorf("version = %+v, want 2", v)
		}
		if n, _, err := e.s.Advance(e.ctx, "ledger", 10, false, versionless(fillLedger(2))); err != nil || n != 3 {
			e.Fatalf("Advance = %d, %v; want every event again", n, err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 2`); n != 3 {
			e.Errorf("the ledger has %d rows, want 3", n)
		}
		// Other projections are where they were.
		e.advance("other", 3, none)
		if err := e.s.Reset(e.ctx, "ledger", ledgerTables, resetLedger(e.s, nil)); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if !e.reached("other", log[2].Position) {
			e.Error("resetting one projection moved another")
		}
	},

	// Reset with no tables named runs what empties tables made elsewhere.
	"ResetEmptiesTablesMadeElsewhere": func(e *env) {
		e.log(2)
		e.advance("seen", 2, seeRecords("seen"))
		if err := e.s.Reset(e.ctx, "seen", nil, func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `DELETE FROM storetest_seen`)
			return err
		}); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if got := e.seen("seen"); len(got) != 0 {
			e.Errorf("the table holds %v after its reset", got)
		}
		e.advance("seen", 2, seeRecords("seen"))
		if got := e.seen("seen"); len(got) != 2 {
			e.Errorf("the table holds %v, want both events again", got)
		}
	},

	// Replay builds the projection's tables from every event of its
	// stream types at once: a rebuild that fails leaves the old ones as
	// they were, with their version.
	"ReplayRebuildsTheTablesAtOnce": func(e *env) {
		e.log(3)
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "savings", ID: "1"},
			Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}}}}, store.Inline{}); err != nil {
			e.Fatal(err)
		}
		log := e.readable(4)
		var accounts []uint64
		for _, r := range log[:3] {
			accounts = append(accounts, r.Position)
		}
		var applied []uint64
		fill := func(generation int) func(context.Context, *sql.Tx, []store.Record) error {
			return func(ctx context.Context, tx *sql.Tx, rs []store.Record) error {
				applied = append(applied, positions(rs)...)
				return fillLedger(generation)(ctx, tx, rs)
			}
		}
		if err := e.s.Replay(e.ctx, "ledger", []string{"account"}, ledgerTables, resetLedger(e.s, &store.ProjectionVersion{Version: 1, Digest: "one"}), fill(1)); err != nil {
			e.Fatalf("Replay: %v", err)
		}
		if !slices.Equal(applied, accounts) {
			e.Errorf("Replay applied %v, want the events of the stream type in the log's order: %v", applied, accounts)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 1`); n != 3 {
			e.Fatalf("the ledger has %d rows, want the 3 events", n)
		}
		if v, ok := e.ledgerVersion(); !ok || v.Version != 1 || v.Digest != "one" {
			e.Fatalf("version = %+v, %v; want 1", v, ok)
		}

		// A rebuild that fails half way.
		unlucky := errors.New("unlucky")
		err := e.s.Replay(e.ctx, "ledger", []string{"account"}, ledgerTables, resetLedger(e.s, &store.ProjectionVersion{Version: 2, Digest: "two"}),
			func(ctx context.Context, tx *sql.Tx, rs []store.Record) error {
				if err := fillLedger(2)(ctx, tx, rs[:1]); err != nil {
					return err
				}
				return unlucky
			})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Replay = %v, want the handler's error", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 1`); n != 3 {
			e.Fatalf("after a failed rebuild the ledger has %d rows of the first build, want 3", n)
		}
		if v, _ := e.ledgerVersion(); v.Version != 1 {
			e.Fatalf("after a failed rebuild the version is %+v, want 1", v)
		}

		applied = nil
		if err := e.s.Replay(e.ctx, "ledger", []string{"account"}, ledgerTables, resetLedger(e.s, &store.ProjectionVersion{Version: 2, Digest: "two"}), fill(2)); err != nil {
			e.Fatalf("Replay: %v", err)
		}
		if n, old := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 2`), e.count(`SELECT count(*) FROM storetest_ledger WHERE generation <> 2`); n != 3 || old != 0 {
			e.Fatalf("the rebuilt ledger has %d rows and %d of the build before, want 3 and none", n, old)
		}
		if v, _ := e.ledgerVersion(); v.Version != 2 || v.Digest != "two" {
			e.Fatalf("version = %+v, want 2", v)
		}
		// Appends go on, and the events are read.
		e.append("more", 0, 1)
		e.readable(5)
	},

	// While a rebuild runs, a reader of the projection's tables sees them
	// as they were or as they will be, never half built, and appends wait
	// for it to end.
	"ARebuildIsSeenWholeOrNotAtAll": func(e *env) {
		e.log(3)
		if err := e.s.Replay(e.ctx, "ledger", []string{"account"}, ledgerTables, resetLedger(e.s, nil), fillLedger(1)); err != nil {
			e.Fatalf("Replay: %v", err)
		}
		other := e.h.Open()
		applying, release := make(chan struct{}), make(chan struct{})
		rebuilt := make(chan error, 1)
		go func() {
			first := true
			rebuilt <- e.s.Replay(e.ctx, "ledger", []string{"account"}, ledgerTables, resetLedger(e.s, nil),
				func(ctx context.Context, tx *sql.Tx, rs []store.Record) error {
					// One row is written when the rebuild waits.
					if err := fillLedger(2)(ctx, tx, rs[:1]); err != nil {
						return err
					}
					if first {
						first = false
						close(applying)
						<-release
					}
					return fillLedger(2)(ctx, tx, rs[1:])
				})
		}()
		// The rebuild ends with the test, whatever fails below.
		finish := sync.OnceFunc(func() { close(release) })
		defer finish()
		select {
		case <-applying:
		case err := <-rebuilt:
			e.Fatalf("Replay returned %v before it applied an event", err)
		case <-time.After(wait):
			e.Fatal("Replay did not apply an event")
		}
		type view struct {
			rows, oldest, newest int
			err                  error
		}
		read := func() view {
			var v view
			v.err = other.DB().QueryRowContext(e.ctx, `SELECT count(*), coalesce(min(generation), 0), coalesce(max(generation), 0) FROM storetest_ledger`).
				Scan(&v.rows, &v.oldest, &v.newest)
			return v
		}
		// A reader either waits for the rebuild or sees the old rows.
		views := make(chan view, 1)
		go func() { views <- read() }()
		// An append waits for the rebuild to end; its inline handler
		// then writes to the tables the rebuild put in place.
		appended := make(chan error, 1)
		go func() {
			_, err := other.Append(e.ctx, events("during", 0, 1), store.Inline{Tx: fillLedger(2)})
			appended <- err
		}()
		select {
		case err := <-appended:
			e.Errorf("an append finished while a rebuild ran: %v", err)
			appended <- err
		case <-time.After(quiet):
		}
		finish()
		if err := <-rebuilt; err != nil {
			e.Fatalf("Replay: %v", err)
		}
		if err := <-appended; err != nil {
			e.Fatalf("Append: %v", err)
		}
		// The reader that began while the rebuild ran saw one build, with
		// or without the event appended since.
		v := <-views
		if v.err != nil {
			e.Fatalf("reading the ledger: %v", v.err)
		}
		if (v.rows != 3 && v.rows != 4) || v.oldest != v.newest || (v.rows == 4 && v.newest != 2) {
			e.Errorf("a reader saw %d rows of generations %d to %d while a rebuild ran, want the rows of one build", v.rows, v.oldest, v.newest)
		}
		// The event appended since was applied once, by its append.
		e.readable(4)
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 2`); n != 4 {
			e.Errorf("the ledger has %d rows, want the 4 events, each once", n)
		}
	},
}
