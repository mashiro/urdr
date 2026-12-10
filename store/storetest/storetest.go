// Package storetest tests implementations of package store's contract, as
// testing/fstest tests file systems: TestStore checks that an adapter does
// what store.Store asks of it, and store/postgres's own tests run it. An
// adapter outside urdr runs it the same way:
//
//	func TestStore(t *testing.T) {
//		storetest.TestStore(t, func(t *testing.T) storetest.Harness {
//			pool := newPool(t) // an empty database of the test's own
//			t.Cleanup(pool.Close)
//			return storetest.Harness{Open: func() store.Store { return mystore.New(pool) }}
//		})
//	}
//
// The tests call the adapter as urdr does, through store.Store alone (using
// Migrate's store.Tx for a few tables of their own, whose names begin with
// storetest_). What they check is what urdr counts on: an event is appended
// only at the version after the one expected, a command's key is recorded once,
// unique claims and inline views commit atomically with events, each shard's
// log is contiguous and ordered, followers advance atomically per shard, and
// leases and claims belong to one process at a time.
//
// For an adapter that takes a coord.Signal and coord.Leases in place of its
// own (Harness.OpenWith), TestStore also runs it with package coordtest's:
// with ones that work (coordtest.Hub), which it must then use, and with ones
// that fail in each way coord's contract allows, with which what is stored
// must come out the same, only later or with work done twice.
package storetest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Harness is how the tests reach one test's database, an empty one that no
// other test uses, which TestStore migrates: how to open the adapter on it,
// and what the adapter's tests can do to it for them.
type Harness struct {
	// Open opens the database as another process would: each call returns
	// another Store on it, with the adapter's own Signal and Leases. The
	// stores are closed when the test ends, if they need to be (testing.T's
	// Cleanup).
	Open func() store.Store

	// OpenWith is Open with the Signal and the Leases the Store takes in
	// place of its own; a nil one leaves the adapter's own. It is nil for
	// an adapter that takes neither, and the tests that need it are skipped.
	OpenWith func(signal coord.Signal, leases coord.Leases) store.Store

	// Lapse makes every claim and retry delay the database holds run out, as
	// time passing would: the claims Due took on scheduled commands, the
	// delays PutOff gave them, and the claims ClaimRequests took on requests.
	// The contract has no clock to turn, so the adapter's tests change what
	// its tables hold. It is nil for an adapter whose tests cannot, and the
	// tests that need it are skipped.
	Lapse func()
}

// wait is how long the tests wait for what should happen.
const wait = 20 * time.Second

// quiet is how long the tests wait for what should not happen.
const quiet = 300 * time.Millisecond

// TestStore tests a store.Store implementation. newHarness returns an empty
// database of the test's own each time it is called; the tests run in
// parallel, each on its own.
//
// The subtests run in parallel, after TestStore has returned: release what
// newHarness opens (a pool, a server) with t.Cleanup, not with a defer in the
// test that calls TestStore.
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
	run("Uniques", uniquesTests)
	run("Views", viewsTests)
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

// The tests' own tables. storetest_seen records what a handler was passed, in
// the handler's transaction: it has no key, so an event recorded twice is two
// rows. storetest_once has a primary key.
var tables = []string{
	`CREATE TABLE IF NOT EXISTS storetest_seen (shard INT2 NOT NULL, seq INT8 NOT NULL, ord INT8 NOT NULL, tag TEXT NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS storetest_once (id INT8 PRIMARY KEY)`,
}

func start(t *testing.T, newHarness func(t *testing.T) Harness) *env {
	t.Helper()
	h := newHarness(t)
	// The context ends before what newHarness opened is closed (Cleanup runs
	// the last one registered first): a call a failed test left waiting on it
	// gives its connection back, which closing a pool waits for.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	e := &env{T: t, h: h, ctx: ctx}
	e.s = e.h.Open()
	if err := e.s.Migrate(ctx, func(ctx context.Context, tx store.Tx) error {
		for _, ddl := range tables {
			if err := tx.Exec(ctx, ddl); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return e
}

// inTx runs fn in a transaction of the adapter's via Migrate.
func (e *env) inTx(fn func(ctx context.Context, tx store.Tx) error) {
	e.Helper()
	if err := e.s.Migrate(e.ctx, fn); err != nil {
		e.Fatal(err)
	}
}

// exec runs a statement of the tests' own on the database.
func (e *env) exec(query string, args ...any) {
	e.Helper()
	e.inTx(func(ctx context.Context, tx store.Tx) error {
		return tx.Exec(ctx, query, args...)
	})
}

// count returns the integer selected by query.
func (e *env) count(query string, args ...any) int {
	e.Helper()
	var n int
	e.inTx(func(ctx context.Context, tx store.Tx) error {
		return tx.QueryRow(ctx, query, args...).Scan(&n)
	})
	return n
}

// seen returns the event keys recorded in storetest_seen under tag, in the
// order they were recorded.
func (e *env) seen(tag string) []store.EventKey {
	e.Helper()
	var out []store.EventKey
	e.inTx(func(ctx context.Context, tx store.Tx) error {
		out = out[:0]
		rows, err := tx.Query(ctx, `SELECT shard, seq FROM storetest_seen WHERE tag = $1 ORDER BY ord`, tag)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var sh int16
			var seq int64
			if err := rows.Scan(&sh, &seq); err != nil {
				return err
			}
			out = append(out, store.EventKey{Shard: sh, Seq: uint64(seq)})
		}
		return rows.Err()
	})
	return out
}

// see records keys in storetest_seen under tag inside tx.
func see(ctx context.Context, tx store.Writer, tag string, keys ...store.EventKey) error {
	for _, k := range keys {
		if err := tx.Exec(ctx,
			`INSERT INTO storetest_seen (shard, seq, ord, tag) SELECT $1, $2, coalesce(max(ord), 0) + 1, $3 FROM storetest_seen`,
			k.Shard, int64(k.Seq), tag,
		); err != nil {
			return err
		}
	}
	return nil
}

// seeRecords is a projection's handler that records what it is passed under tag.
func seeRecords(tag string) func(context.Context, store.Tx, []store.Record) error {
	return func(ctx context.Context, tx store.Tx, records []store.Record) error {
		if records[0].Seq == 0 {
			return store.ErrUnconfirmed
		}
		return see(ctx, tx, tag, eventKeys(records)...)
	}
}

func eventKeys(records []store.Record) []store.EventKey {
	out := make([]store.EventKey, len(records))
	for i, r := range records {
		out[i] = r.Key()
	}
	return out
}

// none is an inline/projection handler that does nothing.
func none(context.Context, store.Tx, []store.Record) error { return nil }

// versionless wraps an apply function as store.AdvanceFunc ignoring ProjectionVersion.
func versionless(apply func(context.Context, store.Tx, []store.Record) error) store.AdvanceFunc {
	return func(ctx context.Context, tx store.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		return apply(ctx, tx, records)
	}
}

func ref(id string) store.StreamRef { return store.StreamRef{Type: "account", ID: id} }

// events constructs a single-stream Append of n events to account-<id> after expected.
func events(id string, expected uint64, n int) store.Append {
	w := store.Write{Stream: ref(id), Expected: expected}
	for i := range n {
		w.Events = append(w.Events, store.NewEvent{Case: "deposited", Data: []byte{byte(expected) + byte(i) + 1}})
	}
	return store.Append{Writes: []store.Write{w}}
}

// saveSnapshot stores a snapshot of account-<id>, which is at version at,
// with an append of no event.
func (e *env) saveSnapshot(id string, at uint64, stateVersion string, s store.Snapshot) error {
	a := events(id, at, 0)
	a.Snapshots = []store.SnapshotWrite{{Stream: ref(id), StateVersion: stateVersion, Snapshot: s}}
	_, err := e.s.Append(e.ctx, a, nil)
	return err
}

// append appends n events to account-<id> after expected.
func (e *env) append(id string, expected uint64, n int) []store.Record {
	e.Helper()
	records, err := e.s.Append(e.ctx, events(id, expected, n), nil)
	if err != nil || len(records) != n {
		e.Fatalf("Append of %d events to %s after version %d = %v, %v", n, id, expected, records, err)
	}
	return records
}

// log appends one event to each of n accounts named 000..n-1 and returns them
// as ReadAfter orders them.
func (e *env) log(n int) []store.Record {
	e.Helper()
	for i := range n {
		e.append(fmt.Sprintf("%03d", i), 0, 1)
	}
	return e.readable(n)
}

// sameShard appends n events to a single stream so they all land on one shard
// with contiguous sequence numbers, and returns the appended records and shard.
func (e *env) sameShard(id string, n int) ([]store.Record, int16) {
	e.Helper()
	recs := e.append(id, 0, n)
	return recs, recs[0].Shard
}

// findDifferentShardStream returns two stream IDs that map to different shards
// when e.s.Shards() > 1 (otherwise returns "a", "b").
func (e *env) findDifferentShardStreams() (a, b store.StreamRef) {
	a = ref("cross-a")
	shA := store.Shard(a, e.s.Shards())
	if e.s.Shards() <= 1 {
		return a, ref("cross-b")
	}
	for i := range 1000 {
		cand := ref(fmt.Sprintf("cross-b-%d", i))
		if store.Shard(cand, e.s.Shards()) != shA {
			return a, cand
		}
	}
	e.Fatalf("could not find a stream on a different shard than %d", shA)
	return a, ref("cross-b")
}

// readable reads all events currently in the log via ReadAfter and asserts
// there are exactly n of them.
func (e *env) readable(n int) []store.Record {
	e.Helper()
	records, _, err := e.s.ReadAfter(e.ctx, nil, nil, n+100)
	if err != nil {
		e.Fatalf("ReadAfter: %v", err)
	}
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

// advanceShard advances projection on one shard by n events.
func (e *env) advanceShard(projection string, shard int16, n int, apply func(context.Context, store.Tx, []store.Record) error) {
	e.Helper()
	passed := 0
	for passed < n {
		got, err := e.s.AdvanceShard(e.ctx, projection, shard, n-passed, false, versionless(apply))
		if err != nil {
			e.Fatalf("AdvanceShard: %v", err)
		}
		if got == 0 {
			e.Fatalf("AdvanceShard(%s, shard %d) passed %d of %d events before stopping", projection, shard, passed, n)
		}
		passed += got
	}
}

// reactShard has reactor react to its next n events on shard and record them.
func (e *env) reactShard(s store.Store, reactor string, shard int16, n int) {
	e.Helper()
	passed := 0
	for passed < n {
		_, done, paused, err := s.ReactShard(e.ctx, reactor, shard, n-passed, func(_ context.Context, records []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(records), nil, nil
		})
		if err != nil {
			e.Fatalf("ReactShard: %v", err)
		}
		if paused {
			e.Fatalf("ReactShard(%s, shard %d): unexpectedly paused", reactor, shard)
		}
		if done == 0 {
			e.Fatalf("ReactShard(%s, shard %d) reacted to %d of %d events before stopping", reactor, shard, passed, n)
		}
		passed += done
	}
}

// processes returns n distinct Store handles on the test's database.
func (e *env) processes(n int) []store.Store {
	out := make([]store.Store, n)
	out[0] = e.s
	for i := 1; i < n; i++ {
		out[i] = e.h.Open()
	}
	return out
}

// reached reports whether follower name has passed every key in keys.
func (e *env) reached(name string, keys ...store.EventKey) bool {
	e.Helper()
	ok, err := e.s.Reached(e.ctx, name, keys)
	if err != nil {
		e.Fatalf("Reached(%s, %v): %v", name, keys, err)
	}
	return ok
}

// failure returns the first failure recorded for name, if any.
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

// requests returns the requests matching f.
func (e *env) requests(f store.RequestFilter) []store.Request {
	e.Helper()
	rs, err := e.s.Requests(e.ctx, f)
	if err != nil {
		e.Fatalf("Requests: %v", err)
	}
	return rs
}
