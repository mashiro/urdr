package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/mysql/mysqltest"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
)

// database is one test's database: open returns another Store on it, as
// another process has.
type database struct {
	rebind func(string) string
	open   func() *urdrsql.Store
}

// each runs the test on every dialect, with an empty database.
func each(t *testing.T, test func(t *testing.T, d database)) {
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		pool := postgrestest.Pool(t, postgrestest.MaxConns(32))
		test(t, database{rebind: postgres.Dialect.Rebind, open: func() *urdrsql.Store {
			db := stdlib.OpenDBFromPool(pool)
			t.Cleanup(func() { _ = db.Close() })
			return urdrsql.New(db, postgres.Dialect)
		}})
	})
	t.Run("mysql", func(t *testing.T) {
		t.Parallel()
		dsn := mysqltest.DSN(t)
		test(t, database{rebind: func(q string) string { return q }, open: func() *urdrsql.Store {
			return mysqltest.OpenDSN(t, dsn).Store
		}})
	})
}

func migrated(t *testing.T, d database, ddl ...string) *urdrsql.Store {
	t.Helper()
	s := d.open()
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range ddl {
		if _, err := s.DB().ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// write is one event for the stream, after the version.
func write(stream string, expected uint64) store.Append {
	return store.Append{Writes: []store.Write{{
		Stream:   store.StreamRef{Type: "account", ID: stream},
		Expected: expected,
		Events:   []store.NewEvent{{Case: "deposited", Data: []byte{1}}},
	}}}
}

func none(context.Context, *sql.Tx, []store.Record) error { return nil }

// versionless is apply as Advance takes it, for a projection without a
// version.
func versionless(apply func(context.Context, *sql.Tx, []store.Record) error) store.AdvanceFunc {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record, _ *store.ProjectionVersion) error {
		return apply(ctx, tx, records)
	}
}

func appendOne(t *testing.T, s *urdrsql.Store, stream string, expected uint64) store.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	records, err := s.Append(ctx, write(stream, expected), none)
	if err != nil || len(records) != 1 {
		t.Fatalf("Append = %v, %v", records, err)
	}
	return records[0]
}

func positions(records []store.Record) []uint64 {
	out := make([]uint64, len(records))
	for i, r := range records {
		out[i] = r.Position
	}
	return out
}

func readAll(t *testing.T, s *urdrsql.Store, after uint64) []uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	records, held, err := s.ReadAfter(ctx, after, 10000)
	if err != nil || held {
		t.Fatalf("ReadAfter(%d) = held %v, %v", after, held, err)
	}
	return positions(records)
}

// applied records, in the projection's transaction, the positions it is
// given and the order they come in: a position applied twice breaks the
// table's key.
const appliedTable = `CREATE TABLE applied (position BIGINT PRIMARY KEY, ord BIGINT NOT NULL)`

func apply(d database) func(context.Context, *sql.Tx, []store.Record) error {
	return func(ctx context.Context, tx *sql.Tx, records []store.Record) error {
		for _, r := range records {
			if _, err := tx.ExecContext(ctx, d.rebind(`INSERT INTO applied (position, ord) SELECT ?, coalesce(max(ord), 0) + 1 FROM applied`), int64(r.Position)); err != nil {
				return err
			}
		}
		return nil
	}
}

func appliedOrder(t *testing.T, s *urdrsql.Store) []uint64 {
	t.Helper()
	rows, err := s.DB().QueryContext(t.Context(), `SELECT position FROM applied ORDER BY ord`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []uint64
	for rows.Next() {
		var p uint64
		if err := rows.Scan(&p); err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// An event whose transaction commits after a later position's is read
// after it, and no reader that passed the later one misses it.
func TestTheLogIsInCommitOrder(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		s := migrated(t, d, appliedTable)
		entered, release := make(chan struct{}), make(chan struct{})
		type result struct {
			records []store.Record
			err     error
		}
		late := make(chan result, 1)
		go func() {
			records, err := s.Append(ctx, write("late", 0), func(context.Context, *sql.Tx, []store.Record) error {
				close(entered)
				<-release
				return nil
			})
			late <- result{records, err}
		}()
		<-entered
		early := appendOne(t, s, "early", 0)
		if got := readAll(t, s, 0); !slices.Equal(got, []uint64{early.Position}) {
			t.Fatalf("read %v with the earlier position uncommitted, want only %d", got, early.Position)
		}
		if n, _, err := s.Advance(ctx, "p", 100, false, versionless(apply(d))); err != nil || n != 1 {
			t.Fatalf("Advance = %d, %v; want the committed event", n, err)
		}
		close(release)
		res := <-late
		if res.err != nil {
			t.Fatal(res.err)
		}
		first := res.records[0].Position
		if first >= early.Position {
			t.Fatalf("the late event has position %d, want one before %d", first, early.Position)
		}
		if got, want := readAll(t, s, 0), []uint64{early.Position, first}; !slices.Equal(got, want) {
			t.Fatalf("the log = %v, want %v", got, want)
		}
		if got := readAll(t, s, early.Position); !slices.Equal(got, []uint64{first}) {
			t.Fatalf("after %d: %v, want the late event", early.Position, got)
		}
		if reached, err := s.Reached(ctx, "p", first); err != nil || reached {
			t.Fatalf("Reached(late) = %v, %v before the projection applied it", reached, err)
		}
		if n, _, err := s.Advance(ctx, "p", 100, false, versionless(apply(d))); err != nil || n != 1 {
			t.Fatalf("Advance = %d, %v; want the late event", n, err)
		}
		if reached, err := s.Reached(ctx, "p", first); err != nil || !reached {
			t.Fatalf("Reached(late) = %v, %v", reached, err)
		}
		if got, want := appliedOrder(t, s), []uint64{early.Position, first}; !slices.Equal(got, want) {
			t.Fatalf("applied %v, want %v", got, want)
		}
		latest, err := s.ReadLatest(ctx, 1)
		if err != nil || len(latest) != 1 || latest[0].Position != first {
			t.Fatalf("ReadLatest = %v, %v; want the late event", positions(latest), err)
		}
	})
}

// Processes that append and advance one projection at once apply every
// event once, in the log's order, whichever of them sequences.
func TestProcessesApplyEachEventOnceInOrder(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		stores := []*urdrsql.Store{migrated(t, d, appliedTable), d.open(), d.open()}
		// Two of them listen, so one runs the sequencer and the other
		// leaves its events to it; the third sequences its own.
		lctx, stop := context.WithCancel(ctx)
		var listening sync.WaitGroup
		for _, s := range stores[:2] {
			ready := make(chan struct{})
			var once sync.Once
			listening.Go(func() {
				_ = s.Listen(lctx, func(coord.Notice) { once.Do(func() { close(ready) }) })
			})
			<-ready
		}
		defer func() {
			stop()
			listening.Wait()
		}()

		const streams, each = 9, 40
		var appending, advancing sync.WaitGroup
		errs := make(chan error, streams+len(stores))
		for i := range streams {
			appending.Go(func() {
				s := stores[i%len(stores)]
				for v := range uint64(each) {
					if _, err := s.Append(ctx, write(fmt.Sprintf("s%d", i), v), none); err != nil {
						errs <- err
						return
					}
				}
			})
		}
		done := make(chan struct{})
		for _, s := range stores {
			advancing.Go(func() {
				for {
					n, _, err := s.Advance(ctx, "p", 7, false, versionless(apply(d)))
					if err != nil {
						errs <- err
						return
					}
					if n > 0 {
						continue
					}
					select {
					case <-done:
						if p, err := s.Progress(ctx, "p"); err != nil {
							errs <- err
							return
						} else if p.Behind == 0 {
							return
						}
					case <-time.After(5 * time.Millisecond):
					}
				}
			})
		}
		appending.Wait()
		close(done)
		advancing.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		log := readAll(t, stores[2], 0)
		if len(log) != streams*each {
			t.Fatalf("the log has %d events, want %d", len(log), streams*each)
		}
		if got := appliedOrder(t, stores[2]); !slices.Equal(got, log) {
			t.Fatalf("applied %d events %v, want the log's %v", len(got), got, log)
		}
	})
}

// The sequencer's low watermark does not pass an event whose transaction
// is still open, however many later ones are sequenced meanwhile.
func TestTheLowWatermarkWaitsForOpenAppends(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		s := migrated(t, d)
		low := func() (low, safe int64) {
			t.Helper()
			if err := s.DB().QueryRowContext(ctx, `SELECT low, safe FROM urdr_log WHERE id = 1`).Scan(&low, &safe); err != nil {
				t.Fatal(err)
			}
			return low, safe
		}
		// The watermark moves up while nothing is open.
		first := appendOne(t, s, "first", 0)
		deadline := time.Now().Add(10 * time.Second)
		for n := uint64(1); ; n++ {
			if l, _ := low(); l >= int64(first.Position) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("the low watermark did not move up")
			}
			time.Sleep(50 * time.Millisecond)
			appendOne(t, s, "first", n)
		}

		entered, release := make(chan struct{}), make(chan struct{})
		late := make(chan error, 1)
		var latePosition uint64
		go func() {
			records, err := s.Append(ctx, write("late", 0), func(_ context.Context, _ *sql.Tx, records []store.Record) error {
				latePosition = records[0].Position
				close(entered)
				<-release
				return nil
			})
			_ = records
			late <- err
		}()
		<-entered
		// Longer than the watermark's bound waits between two moves.
		until := time.Now().Add(1500 * time.Millisecond)
		for n := uint64(0); time.Now().Before(until); n++ {
			appendOne(t, s, "meanwhile", n)
			time.Sleep(10 * time.Millisecond)
		}
		if l, safe := low(); l >= int64(latePosition) || safe >= int64(latePosition) {
			t.Fatalf("low = %d, safe = %d with the event at %d uncommitted", l, safe, latePosition)
		}
		close(release)
		if err := <-late; err != nil {
			t.Fatal(err)
		}
		log := readAll(t, s, 0)
		if len(log) == 0 || log[len(log)-1] != latePosition {
			t.Fatalf("the log ends with %v, want the late event %d", log[max(0, len(log)-3):], latePosition)
		}
		var unsequenced int
		if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM urdr_events WHERE seq IS NULL`).Scan(&unsequenced); err != nil || unsequenced != 0 {
			t.Fatalf("%d events without a seq, %v", unsequenced, err)
		}
	})
}

// A reactor whose place another process moved while it reacted does not
// write what it has to record: the place is compared and set in the
// transaction of its writes, whatever became of its lock.
func TestAReactionThatLostItsPlaceWritesNothing(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		s := migrated(t, d, appliedTable)
		for i := range uint64(3) {
			appendOne(t, s, "a", i)
		}
		other := d.open()
		read, done, _, err := s.React(ctx, "r", 2, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			// As if this process had lost the reactor's lock and another
			// one reacted to the first event meanwhile.
			res, err := other.DB().ExecContext(ctx, `UPDATE urdr_projections SET seq = 1, position = 1 WHERE name = 'r'`)
			if err != nil {
				return 0, nil, err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				if _, err := other.DB().ExecContext(ctx, `INSERT INTO urdr_projections (name, seq, position) VALUES ('r', 1, 1)`); err != nil {
					return 0, nil, err
				}
			}
			return len(records), func(ctx context.Context, tx *sql.Tx) error { return apply(d)(ctx, tx, records) }, nil
		})
		if err != nil || read != 2 || done != 0 {
			t.Fatalf("React = read %d, done %d, %v; want 2 read and none recorded", read, done, err)
		}
		if got := appliedOrder(t, s); len(got) != 0 {
			t.Fatalf("the reaction that lost its place wrote %v", got)
		}
		// It goes on from the place the other process recorded.
		read, done, _, err = s.React(ctx, "r", 10, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return len(records), func(ctx context.Context, tx *sql.Tx) error { return apply(d)(ctx, tx, records) }, nil
		})
		if err != nil || read != 2 || done != 2 {
			t.Fatalf("React = read %d, done %d, %v; want the two events left", read, done, err)
		}
		if got := appliedOrder(t, s); !slices.Equal(got, []uint64{2, 3}) {
			t.Fatalf("applied %v, want the events after the first", got)
		}
	})
}

// Delete and Append on one stream at once leave either the stream
// deleted with no event, or the append refused.
func TestDeleteHoldsAppendsBack(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		s := migrated(t, d)
		for round := range 20 {
			id := fmt.Sprintf("d%d", round)
			ref := store.StreamRef{Type: "account", ID: id}
			appendOne(t, s, id, 0)
			var wg sync.WaitGroup
			var appendErr, deleteErr error
			wg.Go(func() { _, appendErr = s.Append(ctx, write(id, 1), none) })
			wg.Go(func() { deleteErr = s.Delete(ctx, ref, nil) })
			wg.Wait()
			if deleteErr != nil {
				t.Fatalf("Delete: %v", deleteErr)
			}
			if appendErr != nil && !errors.Is(appendErr, store.ErrDeleted) && !errors.Is(appendErr, store.ErrVersionConflict) {
				t.Fatalf("Append: %v", appendErr)
			}
			var n int
			if err := s.DB().QueryRowContext(ctx, d.rebind(`SELECT count(*) FROM urdr_events WHERE stream_type = 'account' AND stream_id = ?`), id).Scan(&n); err != nil || n != 0 {
				t.Fatalf("round %d: %d events left of the deleted stream (append: %v), %v", round, n, appendErr, err)
			}
		}
		// Appends go on afterwards.
		appendOne(t, s, "after", 0)
		if log := readAll(t, s, 0); len(log) == 0 {
			t.Fatal("nothing in the log after the deletes")
		}
	})
}

func TestMigrateTwice(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		s := migrated(t, d)
		if err := d.open().Migrate(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		appendOne(t, s, "a", 0)
		if _, err := s.Append(t.Context(), write("a", 0), none); !errors.Is(err, store.ErrVersionConflict) {
			t.Fatalf("Append at a taken version = %v, want ErrVersionConflict", err)
		}
		if !strings.Contains(fmt.Sprint(readAll(t, s, 0)), "1") {
			t.Fatal("the event is not in the log")
		}
	})
}

// A transaction that appends and stays open holds no other append back,
// also while the low watermark's bound waits for it to move up: neither
// one of the generation the bound waits for, nor one of the next.
func TestALongAppendHoldsNoOtherBack(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx := t.Context()
		s := migrated(t, d)
		lctx, stop := context.WithCancel(ctx)
		listening, stopped := make(chan struct{}), make(chan struct{})
		var once sync.Once
		go func() {
			defer close(stopped)
			_ = s.Listen(lctx, func(coord.Notice) { once.Do(func() { close(listening) }) })
		}()
		defer func() {
			stop()
			<-stopped
		}()
		<-listening
		generation := func() (gen int64) {
			t.Helper()
			if err := s.DB().QueryRowContext(ctx, `SELECT max(gen) FROM urdr_barrier`).Scan(&gen); err != nil {
				t.Fatal(err)
			}
			return gen
		}
		// long appends an event in a transaction that stays open until
		// the channel it returns is closed.
		long := func(stream string) (release chan struct{}, done chan error) {
			entered := make(chan struct{})
			release, done = make(chan struct{}), make(chan error, 1)
			go func() {
				_, err := s.Append(ctx, write(stream, 0), func(context.Context, *sql.Tx, []store.Record) error {
					close(entered)
					<-release
					return nil
				})
				done <- err
			}()
			<-entered
			return release, done
		}
		var short uint64
		var worst time.Duration
		appendShort := func() {
			t.Helper()
			start := time.Now()
			appendOne(t, s, "short", short)
			short++
			worst = max(worst, time.Since(start))
			time.Sleep(5 * time.Millisecond)
		}

		first := generation()
		release1, done1 := long("long1")
		// The bound adds a generation and waits for the first long
		// transaction, which holds the one before.
		for deadline := time.Now().Add(20 * time.Second); generation() == first; {
			if time.Now().After(deadline) {
				t.Fatal("the bound did not add a generation")
			}
			appendShort()
		}
		// The second holds the new generation when the first ends.
		release2, done2 := long("long2")
		close(release1)
		if err := <-done1; err != nil {
			t.Fatal(err)
		}
		for until := time.Now().Add(1500 * time.Millisecond); time.Now().Before(until); {
			appendShort()
		}
		close(release2)
		if err := <-done2; err != nil {
			t.Fatal(err)
		}
		t.Logf("the slowest of %d short appends took %v", short, worst)
		if worst > 500*time.Millisecond {
			t.Fatalf("a short append took %v while another transaction that appends was open", worst)
		}
	})
}
