// Package storetest tests implementations of package store's contract, as
// testing/fstest tests file systems: TestStore checks that an adapter
// does what store.Store asks of it, and each adapter's own tests run it
// (store/postgres's, store/sql's with PostgreSQL's dialect, store/mysql's
// with MySQL's, and store/sqlite's do). An adapter outside urdr runs it
// the same way:
//
//	func TestStore(t *testing.T) {
//		storetest.TestStore(t, func(t *testing.T) storetest.Harness {
//			db := newDatabase(t) // an empty database of the test's own
//			t.Cleanup(func() { _ = db.Close() })
//			return storetest.Harness{Open: func() store.Store { return mystore.New(db) }}
//		})
//	}
//
// The tests call the adapter as urdr does, through store.Store alone,
// and through database/sql for a few tables of their own, whose names
// begin with storetest_. What they check is what urdr counts on, in
// particular what decides what is stored: an event is appended only at
// the version after the one expected, a command's key is recorded once,
// the log's readers never pass over an event that commits late, a
// projection's or reactor's position moves only from where its events
// were read, a claim is one process's until it runs out. The adapter's
// own Signal and Leases are tested through it: what one Store changes,
// another's Listen tells of, and a reactor reacts in one Store at a time.
//
// For an adapter that takes a coord.Signal and coord.Leases in place of
// its own (Harness.OpenWith), TestStore also runs it with package
// coordtest's: with ones that work (coordtest.Hub), which it must then
// use, and with ones that fail in each way coord's contract allows, with
// which what is stored must come out the same, only later or with work
// done twice.
package storetest

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Harness is how the tests reach one test's database, an empty one that
// no other test uses, which TestStore migrates: how to open the adapter
// on it, and what the adapter's tests can do to it for them.
type Harness struct {
	// Open opens the database as another process would: each call
	// returns another Store on it, with the adapter's own Signal and
	// Leases. The stores are closed when the test ends, if they need to
	// be (testing.T's Cleanup).
	Open func() store.Store

	// OneProcess says that the adapter is meant for one process
	// (store/sqlite): its reactors' leases are the process's own, so the
	// tests that have one reactor react in several processes at once have
	// it react in several goroutines of one process instead. Open still
	// returns another Store on the database, as a process started after
	// the first stopped, or a console reading beside it, has.
	OneProcess bool

	// OpenWith is Open with the Signal and the Leases the Store takes in
	// place of its own; a nil one leaves the adapter's own. It is nil for
	// an adapter that takes neither, and the tests that need it are
	// skipped.
	OpenWith func(signal coord.Signal, leases coord.Leases) store.Store

	// Lapse makes every claim the database holds run out, as the time
	// passing would: the claims Due took on scheduled commands, the
	// delays PutOff gave them, and the claims ClaimRequests took on
	// requests. The contract has no clock to turn, so the adapter's
	// tests change what its tables hold. It is nil for an adapter whose
	// tests cannot, and the tests that need it are skipped.
	Lapse func()
}

// wait is how long the tests wait for what should happen.
const wait = 20 * time.Second

// quiet is how long the tests wait for what should not happen.
const quiet = 300 * time.Millisecond

// TestStore tests a store.Store implementation. newHarness returns an
// empty database of the test's own each time it is called; the tests run
// in parallel, each on its own.
//
// The subtests run in parallel, after TestStore has returned: release
// what newHarness opens (a pool, a server) with t.Cleanup, not with a
// defer in the test that calls TestStore.
func TestStore(t *testing.T, newHarness func(t *testing.T) Harness) {
	run := func(name string, tests map[string]func(*env)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for name, test := range tests {
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					test(start(t, newHarness))
				})
			}
		})
	}
	run("Database", databaseTests)
	run("Events", eventsTests)
	run("Log", logTests)
	run("Followers", followersTests)
	run("Steps", stepsTests)
	run("Rebuild", rebuildTests)
	run("Overview", overviewTests)
	run("Timers", timersTests)
	run("RequestQueue", requestTests)
	run("Notices", noticesTests)
	run("Coord", coordTests)
}

// env is one test on its database.
type env struct {
	*testing.T
	h   Harness
	ctx context.Context
	// s is a Store on the database, migrated.
	s store.Store
}

// The tests' own tables. seen records what a handler was passed, in the
// handler's transaction: it has no key, so an event recorded twice is
// two rows. once has a key.
var tables = []string{
	`CREATE TABLE storetest_seen (position BIGINT NOT NULL, ord BIGINT NOT NULL, tag VARCHAR(64) NOT NULL)`,
	`CREATE TABLE storetest_once (id BIGINT PRIMARY KEY)`,
}

func start(t *testing.T, newHarness func(t *testing.T) Harness) *env {
	t.Helper()
	h := newHarness(t)
	// The context ends before what newHarness opened is closed (Cleanup
	// runs the last one registered first): a call a failed test left
	// waiting on it gives its connection back, which closing a pool
	// waits for.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	e := &env{T: t, h: h, ctx: ctx}
	e.s = e.h.Open()
	if err := e.s.Migrate(ctx, nil); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	for _, ddl := range tables {
		e.exec(ddl)
	}
	return e
}

// exec runs a statement of the tests' own on the database.
func (e *env) exec(query string) {
	e.Helper()
	if _, err := e.s.DB().ExecContext(e.ctx, query); err != nil {
		e.Fatalf("%s: %v", query, err)
	}
}

// count returns the number a query of the tests' own selects.
func (e *env) count(query string) int {
	e.Helper()
	var n int
	if err := e.s.DB().QueryRowContext(e.ctx, query).Scan(&n); err != nil {
		e.Fatalf("%s: %v", query, err)
	}
	return n
}

// seen returns the positions recorded in storetest_seen under the tag,
// in the order they were recorded.
func (e *env) seen(tag string) []uint64 {
	e.Helper()
	rows, err := e.s.DB().QueryContext(e.ctx, fmt.Sprintf(`SELECT position FROM storetest_seen WHERE tag = '%s' ORDER BY ord`, tag))
	if err != nil {
		e.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []uint64
	for rows.Next() {
		var p int64
		if err := rows.Scan(&p); err != nil {
			e.Fatal(err)
		}
		out = append(out, uint64(p))
	}
	if err := rows.Err(); err != nil {
		e.Fatal(err)
	}
	return out
}

// see records the positions in storetest_seen under the tag, in the
// transaction. The statements have no placeholders, which the databases
// write differently.
func see(ctx context.Context, tx *sql.Tx, tag string, positions ...uint64) error {
	for _, p := range positions {
		if _, err := tx.ExecContext(ctx, fmt.Sprintf(
			`INSERT INTO storetest_seen (position, ord, tag) SELECT %d, coalesce(max(ord), 0) + 1, '%s' FROM storetest_seen`, p, tag)); err != nil {
			return err
		}
	}
	return nil
}

// queueSee is see as queued statements, each failing with fail when it
// is not nil.
func queueSee(tag string, fail func(error) error, positions ...uint64) []store.Statement {
	out := make([]store.Statement, len(positions))
	for i, p := range positions {
		out[i] = store.Statement{Query: fmt.Sprintf(
			`INSERT INTO storetest_seen (position, ord, tag) SELECT %d, coalesce(max(ord), 0) + 1, '%s' FROM storetest_seen`, p, tag),
			Fail: fail}
	}
	return out
}

// queueRecords is an inline that queues see's statements for the records
// under the tag.
func queueRecords(tag string) store.Inline {
	return store.Inline{Queue: func(_ context.Context, records []store.Record) ([]store.Statement, error) {
		return queueSee(tag, nil, positions(records)...), nil
	}}
}

// seeRecords is a projection's handler that records what it is passed
// under the tag.
func seeRecords(tag string) func(context.Context, *sql.Tx, []store.Record) error {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		return see(ctx, tx, tag, positions(records)...)
	}
}

func positions(records []store.Record) []uint64 {
	out := make([]uint64, len(records))
	for i, r := range records {
		out[i] = r.Position
	}
	return out
}

// none is a handler that does nothing.
func none(context.Context, *sql.Tx, []store.Record) error { return nil }

// versionless is apply as Advance takes it, for a projection that is
// not passed the version of its tables.
func versionless(apply func(context.Context, *sql.Tx, []store.Record) error) store.AdvanceFunc {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, apply(ctx, tx, records)
	}
}

func ref(id string) store.StreamRef { return store.StreamRef{Type: "account", ID: id} }

// events is n events to append to the account with the id, after the
// version.
func events(id string, expected uint64, n int) store.Append {
	w := store.Write{Stream: ref(id), Expected: expected}
	for i := range n {
		w.Events = append(w.Events, store.NewEvent{Case: "deposited", Data: []byte{byte(expected) + byte(i) + 1}})
	}
	return store.Append{Writes: []store.Write{w}}
}

// append appends n events to the account with the id, after the version.
func (e *env) append(id string, expected uint64, n int) []store.Record {
	e.Helper()
	records, err := e.s.Append(e.ctx, events(id, expected, n), store.Inline{})
	if err != nil || len(records) != n {
		e.Fatalf("Append of %d events to %s after version %d = %v, %v", n, id, expected, records, err)
	}
	return records
}

// log appends an event to each of n accounts, named by their number, and
// returns the events as the log has them once it has them all: a
// transaction running elsewhere on a database's server can hold events
// back for a moment.
func (e *env) log(n int) []store.Record {
	e.Helper()
	for i := range n {
		e.append(fmt.Sprintf("%03d", i), 0, 1)
	}
	return e.readable(n)
}

// readable waits until the log has n events to read, and returns them.
func (e *env) readable(n int) []store.Record {
	e.Helper()
	var records []store.Record
	e.eventually(fmt.Sprintf("the log has %d events to read", n), func() bool {
		var err error
		records, _, err = e.s.ReadAfter(e.ctx, 0, n+100)
		if err != nil {
			e.Fatalf("ReadAfter: %v", err)
		}
		return len(records) >= n
	})
	if len(records) != n {
		e.Fatalf("the log has %d events, want %d", len(records), n)
	}
	return records
}

// eventually waits until cond holds.
func (e *env) eventually(what string, cond func() bool) {
	e.Helper()
	deadline := time.Now().Add(wait)
	for !cond() {
		if time.Now().After(deadline) {
			e.Fatalf("after %v, not yet: %s", wait, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// advance has the projection pass n events, one round after another.
func (e *env) advance(projection string, n int, apply func(context.Context, *sql.Tx, []store.Record) error) {
	e.Helper()
	passed := 0
	e.eventually(fmt.Sprintf("%s passes %d events", projection, n), func() bool {
		got, _, err := e.s.Advance(e.ctx, projection, n-passed, false, versionless(apply))
		if err != nil {
			e.Fatalf("Advance: %v", err)
		}
		passed += got
		return passed >= n
	})
}

// reactTo has the reactor react to its next n events and record them.
func (e *env) reactTo(s store.Store, reactor string, n int) {
	e.Helper()
	passed := 0
	e.eventually(fmt.Sprintf("%s reacts to %d events", reactor, n), func() bool {
		_, done, _, _, err := s.React(e.ctx, reactor, reactor, n-passed, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return len(records), nil, nil
		})
		if err != nil {
			e.Fatalf("React: %v", err)
		}
		passed += done
		return passed >= n
	})
}

// processes returns n Stores on the database that work at once: one for
// each of n processes, or the one Store n times for an adapter meant
// for one process.
func (e *env) processes(n int) []store.Store {
	out := make([]store.Store, n)
	for i := range out {
		out[i] = e.s
		if !e.h.OneProcess && i > 0 {
			out[i] = e.h.Open()
		}
	}
	return out
}

// reached reports whether the projection or reactor has passed the
// event at the position.
func (e *env) reached(name string, position uint64) bool {
	e.Helper()
	ok, err := e.s.Reached(e.ctx, name, position)
	if err != nil {
		e.Fatalf("Reached(%s, %d): %v", name, position, err)
	}
	return ok
}

// inTx runs fn in a transaction of the adapter's: Migrate is the
// contract's way to run something in one.
func (e *env) inTx(fn func(ctx context.Context, tx *sql.Tx) error) {
	e.Helper()
	if err := e.s.Migrate(e.ctx, fn); err != nil {
		e.Fatal(err)
	}
}

// failure returns the failure recorded for the name, if there is one.
func (e *env) failure(name string) (store.Failure, bool) {
	e.Helper()
	failures, err := e.s.Failures(e.ctx)
	if err != nil {
		e.Fatalf("Failures: %v", err)
	}
	for _, f := range failures {
		if f.Name == name {
			return f, true
		}
	}
	return store.Failure{}, false
}

// requests returns the requests the filter names.
func (e *env) requests(f store.RequestFilter) []store.Request {
	e.Helper()
	rs, err := e.s.Requests(e.ctx, f)
	if err != nil {
		e.Fatalf("Requests: %v", err)
	}
	return rs
}
