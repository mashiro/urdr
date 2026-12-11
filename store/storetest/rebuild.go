package storetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/store"
)

const createLedgerDDL = `CREATE TABLE IF NOT EXISTS storetest_ledger (shard INT2 NOT NULL, seq INT8 NOT NULL, generation INT8 NOT NULL, PRIMARY KEY (shard, seq))`

// clearLedger deletes all rows from storetest_ledger and optionally records v.
func clearLedger(s store.Store, v *store.ProjectionVersion) func(context.Context, store.Tx) error {
	return func(ctx context.Context, tx store.Tx) error {
		if err := tx.Exec(ctx, `DELETE FROM storetest_ledger`); err != nil {
			return err
		}
		if v == nil {
			return nil
		}
		return s.SetProjectionVersion(ctx, tx, "ledger", *v)
	}
}

func fillLedger(generation int) func(context.Context, store.Tx, []store.Record) error {
	return func(ctx context.Context, tx store.Tx, records []store.Record) error {
		for _, r := range records {
			if err := tx.Exec(ctx, `INSERT INTO storetest_ledger (shard, seq, generation) VALUES ($1, $2, $3)`,
				r.Shard, int64(r.Seq), generation); err != nil {
				return err
			}
		}
		return nil
	}
}

func (e *env) ledgerVersion() (v store.ProjectionVersion, ok bool) {
	e.Helper()
	e.inTx(func(ctx context.Context, tx store.Tx) error {
		var err error
		v, ok, err = e.s.ProjectionVersion(ctx, tx, "ledger")
		return err
	})
	return v, ok
}

var rebuildTests = map[string]func(*env){
	// ProjectionVersions reads the recorded versions of the projections named.
	"TheVersionsOfProjectionsAreReadTogether": func(e *env) {
		got, err := e.s.ProjectionVersions(e.ctx, []string{"ledger", "other"})
		if err != nil || len(got) != 0 {
			e.Fatalf("versions of unrecorded projections = %v, %v", got, err)
		}
		want := store.ProjectionVersion{Version: 2, Digest: "two"}
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			if err := e.s.SetProjectionVersion(ctx, tx, "unasked", store.ProjectionVersion{Version: 9, Digest: "nine"}); err != nil {
				return err
			}
			return e.s.SetProjectionVersion(ctx, tx, "ledger", want)
		})
		got, err = e.s.ProjectionVersions(e.ctx, []string{"ledger", "other"})
		if err != nil || len(got) != 1 || got["ledger"] != want {
			e.Fatalf("versions = %v, %v; want ledger's %+v alone", got, err, want)
		}
	},
	// ProjectionVersion is recorded inside its transaction and rolls back on failure.
	"TheProjectionsVersionIsRecordedInItsTransaction": func(e *env) {
		if v, ok := e.ledgerVersion(); ok {
			e.Fatalf("version of unrecorded projection = %+v", v)
		}
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
			if err := e.s.SetProjectionVersion(ctx, tx, "ledger", store.ProjectionVersion{Version: 1, Digest: "one"}); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Migrate = %v, want unlucky", err)
		}
		if v, ok := e.ledgerVersion(); ok {
			e.Fatalf("version recorded in rolled-back tx = %+v", v)
		}
		for _, v := range []store.ProjectionVersion{{Version: 1, Digest: "one"}, {Version: 3, Digest: ""}} {
			e.inTx(func(ctx context.Context, tx store.Tx) error {
				if err := e.s.SetProjectionVersion(ctx, tx, "ledger", v); err != nil {
					return err
				}
				got, ok, err := e.s.ProjectionVersion(ctx, tx, "ledger")
				if err == nil && (!ok || got != v) {
					err = fmt.Errorf("in-tx ProjectionVersion = %+v, %v; want %+v", got, ok, v)
				}
				return err
			})
			if got, ok := e.ledgerVersion(); !ok || got != v {
				e.Errorf("ProjectionVersion = %+v, %v; want %+v", got, ok, v)
			}
		}
		e.inTx(func(ctx context.Context, tx store.Tx) error {
			if _, ok, err := e.s.ProjectionVersion(ctx, tx, "other"); err != nil || ok {
				return fmt.Errorf("other projection version = %v, %v", ok, err)
			}
			return nil
		})
	},

	// AdvanceShard passes ProjectionVersion when versioned=true, matching
	// ProjectionVersion inside the transaction, and nil when versioned=false.
	"AdvanceShardPassesTheVersionOfTheTables": func(e *env) {
		recs, sh := e.sameShard("acc", 4)
		keys := eventKeys(recs)
		round := func(versioned bool) (passed *store.ProjectionVersion, key store.EventKey) {
			e.Helper()
			n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 1, versioned, func(ctx context.Context, tx store.Tx, rs []store.Record, v *store.ProjectionVersion) error {
				passed, key = v, rs[0].Key()
				if !versioned {
					return nil
				}
				recorded, ok, err := e.s.ProjectionVersion(ctx, tx, "ledger")
				if err == nil && (ok != (v != nil) || ok && recorded != *v) {
					err = fmt.Errorf("round got %+v, ProjectionVersion returned %+v, %v", v, recorded, ok)
				}
				return err
			})
			if err != nil || n != 1 {
				e.Fatalf("AdvanceShard = %d, %v", n, err)
			}
			return passed, key
		}
		if v, _ := round(true); v != nil {
			e.Errorf("version passed with none recorded = %+v, want nil", *v)
		}
		one := store.ProjectionVersion{Version: 3, Digest: "abc"}
		e.inTx(func(ctx context.Context, tx store.Tx) error { return e.s.SetProjectionVersion(ctx, tx, "ledger", one) })
		if v, at := round(true); v == nil || *v != one || at != keys[1] {
			e.Errorf("round at %v got %+v, want %+v at %v", at, v, one, keys[1])
		}
		if v, _ := round(false); v != nil {
			e.Errorf("version passed with versioned=false = %+v, want nil", *v)
		}
		// Another projection does not see ledger's version.
		n, err := e.s.AdvanceShard(e.ctx, "other", sh, 10, true, func(_ context.Context, _ store.Tx, _ []store.Record, v *store.ProjectionVersion) error {
			if v != nil {
				return fmt.Errorf("other projection got version %+v", *v)
			}
			return nil
		})
		if err != nil || n != 4 {
			e.Errorf("AdvanceShard(other) = %d, %v", n, err)
		}
		// Reset updates the version and resets cursors to 0.
		two := store.ProjectionVersion{Version: 4, Digest: "def"}
		if err := e.s.Reset(e.ctx, "ledger", nil, func(ctx context.Context, tx store.Tx) error {
			return e.s.SetProjectionVersion(ctx, tx, "ledger", two)
		}); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if v, at := round(true); v == nil || *v != two || at != keys[0] {
			e.Errorf("after Reset round at %v got %+v, want %+v at %v", at, v, two, keys[0])
		}
	},

	// Under concurrent Resets and AdvanceShards, every round's passed version
	// matches ProjectionVersion inside its own SERIALIZABLE transaction.
	"ARoundIsPassedTheVersionItsTransactionSees": func(e *env) {
		const resets = 8
		_, sh := e.sameShard("acc", 6)
		record := func(s store.Store, version int64) func(context.Context, store.Tx) error {
			return func(ctx context.Context, tx store.Tx) error {
				return s.SetProjectionVersion(ctx, tx, "ledger", store.ProjectionVersion{Version: version, Digest: fmt.Sprint(version)})
			}
		}
		if err := e.s.Reset(e.ctx, "ledger", nil, record(e.s, 1)); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		stores := e.processes(3)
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
				time.Sleep(5 * time.Millisecond)
			}
		})
		for _, s := range stores[1:] {
			wg.Go(func() {
				for {
					last := done.Load()
					n, err := s.AdvanceShard(e.ctx, "ledger", sh, 2, true, func(ctx context.Context, tx store.Tx, _ []store.Record, v *store.ProjectionVersion) error {
						rounds.Add(1)
						recorded, ok, err := s.ProjectionVersion(ctx, tx, "ledger")
						if err == nil && (!ok || v == nil || recorded != *v) {
							err = fmt.Errorf("passed %+v, tx saw %+v, %v", v, recorded, ok)
						}
						return err
					})
					if err != nil {
						e.Errorf("AdvanceShard: %v", err)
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

	// Reset empties the projection's tables, clears shard cursors, skipped
	// events, and failures, and rolls back on error when tables is nil.
	"ResetStartsTheProjectionOver": func(e *env) {
		e.exec(createLedgerDDL)
		recs, sh := e.sameShard("acc", 3)
		if err := e.s.Reset(e.ctx, "ledger", nil, clearLedger(e.s, &store.ProjectionVersion{Version: 1})); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 2, false, func(ctx context.Context, tx store.Tx, rs []store.Record, _ *store.ProjectionVersion) error {
			if err := e.s.Skip(ctx, tx, "ledger", rs[1].Key(), "broken"); err != nil {
				return err
			}
			return fillLedger(1)(ctx, tx, rs[:1])
		})
		if err != nil || n != 2 {
			e.Fatalf("AdvanceShard = %d, %v", n, err)
		}
		e.stopOn("ledger", recs[2].Key(), "boom")

		// A failed Reset rolls back table changes, version, cursors, skipped, and failure.
		unlucky := errors.New("unlucky")
		if err := e.s.Reset(e.ctx, "ledger", nil, func(ctx context.Context, tx store.Tx) error {
			if err := clearLedger(e.s, &store.ProjectionVersion{Version: 2})(ctx, tx); err != nil {
				return err
			}
			return unlucky
		}); !errors.Is(err, unlucky) {
			e.Fatalf("Reset = %v, want unlucky", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger`); n != 1 || !e.reached("ledger", recs[1].Key()) {
			e.Fatalf("after failed Reset: rows=%d, reached=%v", n, e.reached("ledger", recs[1].Key()))
		}
		if v, _ := e.ledgerVersion(); v.Version != 1 {
			e.Fatalf("after failed Reset: version=%+v, want 1", v)
		}

		// Successful Reset clears everything for ledger while leaving other projections intact.
		e.advanceShard("other", sh, 3, none)
		if err := e.s.Reset(e.ctx, "ledger", nil, clearLedger(e.s, &store.ProjectionVersion{Version: 2})); err != nil {
			e.Fatalf("Reset: %v", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger`); n != 0 {
			e.Errorf("ledger has %d rows after Reset", n)
		}
		if p, err := e.s.Progress(e.ctx, "ledger"); err != nil || p.TotalEvents != 0 || p.Behind != 3 {
			e.Errorf("Progress = %+v, %v; want TotalEvents=0, Behind=3", p, err)
		}
		if skipped, err := e.s.Skipped(e.ctx, "ledger"); err != nil || len(skipped) != 0 {
			e.Errorf("Skipped after Reset = %+v, %v; want empty", skipped, err)
		}
		if f, ok := e.failure("ledger"); ok {
			e.Errorf("Failure after Reset = %+v; want none", f)
		}
		if v, _ := e.ledgerVersion(); v.Version != 2 {
			e.Errorf("version = %+v, want 2", v)
		}
		if !e.reached("other", recs[2].Key()) {
			e.Error("resetting ledger moved other projection")
		}
		if n, err := e.s.AdvanceShard(e.ctx, "ledger", sh, 10, false, versionless(fillLedger(2))); err != nil || n != 3 {
			e.Fatalf("AdvanceShard after Reset = %d, %v; want 3", n, err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 2`); n != 3 {
			e.Errorf("ledger has %d generation-2 rows, want 3", n)
		}
	},

	// Reset with explicit tables drops them and recreates them in reset.
	"ResetWithTablesDropsAndRecreates": func(e *env) {
		e.exec(`CREATE TABLE storetest_dropme (id INT8 PRIMARY KEY)`)
		e.exec(`INSERT INTO storetest_dropme (id) VALUES (1)`)
		_, sh := e.sameShard("acc", 2)
		e.advanceShard("dropproj", sh, 2, none)

		if err := e.s.Reset(e.ctx, "dropproj", []string{"storetest_dropme"}, func(ctx context.Context, tx store.Tx) error {
			return tx.Exec(ctx, `CREATE TABLE storetest_dropme (id INT8 PRIMARY KEY, v TEXT NOT NULL)`)
		}); err != nil {
			e.Fatalf("Reset with tables: %v", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_dropme`); n != 0 {
			e.Errorf("storetest_dropme has %d rows, want 0", n)
		}
		if p, err := e.s.Progress(e.ctx, "dropproj"); err != nil || p.TotalEvents != 0 || p.Behind != 2 {
			e.Errorf("Progress = %+v, %v; want TotalEvents=0, Behind=2", p, err)
		}
	},

	// Replay rebuilds across all shards for the requested stream types (or all
	// types when empty), and rolls back atomically on error.
	"ReplayRebuildsTheTablesAtOnce": func(e *env) {
		e.exec(createLedgerDDL)
		e.log(3)
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "savings", ID: "1"},
			Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}}}}, nil); err != nil {
			e.Fatal(err)
		}
		e.readable(4)

		applied := map[store.EventKey]int{}
		fill := func(generation int) func(context.Context, store.Tx, []store.Record) error {
			return func(ctx context.Context, tx store.Tx, rs []store.Record) error {
				for _, r := range rs {
					applied[r.Key()]++
				}
				return fillLedger(generation)(ctx, tx, rs)
			}
		}
		if err := e.s.Replay(e.ctx, "ledger", []string{"account"}, nil, clearLedger(e.s, &store.ProjectionVersion{Version: 1, Digest: "one"}), fill(1)); err != nil {
			e.Fatalf("Replay: %v", err)
		}
		if len(applied) != 3 {
			e.Errorf("Replay applied %d distinct events, want 3 account events", len(applied))
		}
		for k, n := range applied {
			if n != 1 {
				e.Errorf("event %v applied %d times, want 1", k, n)
			}
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 1`); n != 3 {
			e.Fatalf("ledger has %d rows, want 3", n)
		}
		if v, ok := e.ledgerVersion(); !ok || v.Version != 1 || v.Digest != "one" {
			e.Fatalf("version = %+v, %v; want 1", v, ok)
		}

		// Failing Replay leaves previous build and version untouched.
		unlucky := errors.New("unlucky")
		err := e.s.Replay(e.ctx, "ledger", []string{"account"}, nil, clearLedger(e.s, &store.ProjectionVersion{Version: 2, Digest: "two"}),
			func(ctx context.Context, tx store.Tx, rs []store.Record) error {
				if err := fillLedger(2)(ctx, tx, rs[:1]); err != nil {
					return err
				}
				return unlucky
			})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Replay = %v, want unlucky", err)
		}
		if n := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 1`); n != 3 {
			e.Fatalf("after failed Replay ledger has %d gen-1 rows, want 3", n)
		}
		if v, _ := e.ledgerVersion(); v.Version != 1 {
			e.Fatalf("after failed Replay version = %+v, want 1", v)
		}

		// Replay with empty types replays all stream types (4 events).
		applied = map[store.EventKey]int{}
		if err := e.s.Replay(e.ctx, "ledger", nil, nil, clearLedger(e.s, &store.ProjectionVersion{Version: 2, Digest: "two"}), fill(2)); err != nil {
			e.Fatalf("Replay(all types): %v", err)
		}
		if n, old := e.count(`SELECT count(*) FROM storetest_ledger WHERE generation = 2`), e.count(`SELECT count(*) FROM storetest_ledger WHERE generation <> 2`); n != 4 || old != 0 {
			e.Fatalf("rebuilt ledger has %d gen-2 and %d old rows, want 4 and 0", n, old)
		}
		if v, _ := e.ledgerVersion(); v.Version != 2 || v.Digest != "two" {
			e.Fatalf("version = %+v, want 2", v)
		}
	},
}
