package sql_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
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
	open   func(opts ...urdrsql.Option) *urdrsql.Store
}

// each runs the test on every dialect, with an empty database.
func each(t *testing.T, test func(t *testing.T, d database)) {
	t.Run("postgres", func(t *testing.T) {
		t.Parallel()
		pool := postgrestest.Pool(t, postgrestest.MaxConns(32))
		test(t, database{rebind: postgres.Dialect.Rebind, open: func(opts ...urdrsql.Option) *urdrsql.Store {
			db := stdlib.OpenDBFromPool(pool)
			t.Cleanup(func() { _ = db.Close() })
			return urdrsql.New(db, postgres.Dialect, opts...)
		}})
	})
	t.Run("mysql", func(t *testing.T) {
		t.Parallel()
		dsn := mysqltest.DSN(t)
		test(t, database{rebind: func(q string) string { return q }, open: func(opts ...urdrsql.Option) *urdrsql.Store {
			return mysqltest.OpenDSN(t, dsn, opts...).Store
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
	return func(ctx context.Context, tx *sql.Tx, records []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, apply(ctx, tx, records)
	}
}

func appendOne(t *testing.T, s *urdrsql.Store, stream string, expected uint64) store.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	records, err := s.Append(ctx, write(stream, expected), store.Inline{})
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
			records, err := s.Append(ctx, write("late", 0), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
				close(entered)
				<-release
				return nil
			}})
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
					if _, err := s.Append(ctx, write(fmt.Sprintf("s%d", i), v), store.Inline{}); err != nil {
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
			records, err := s.Append(ctx, write("late", 0), store.Inline{Tx: func(_ context.Context, _ *sql.Tx, records []store.Record) error {
				latePosition = records[0].Position
				close(entered)
				<-release
				return nil
			}})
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
		read, done, _, _, err := s.React(ctx, "r", "r", 2, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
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
		read, done, _, _, err = s.React(ctx, "r", "r", 10, func(ctx context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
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
			wg.Go(func() { _, appendErr = s.Append(ctx, write(id, 1), store.Inline{}) })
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
				_, err := s.Append(ctx, write(stream, 0), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
					close(entered)
					<-release
					return nil
				}})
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

// refusing is Leases that never give a lease, and count how often they
// were asked for one.
type refusing struct{ asked atomic.Int64 }

func (l *refusing) TryAcquire(context.Context, string) (coord.Lease, bool, error) {
	l.asked.Add(1)
	return nil, false, nil
}

// A NoticeCommitted the Signal brings wakes the process's sequencer,
// which then looks at once rather than at its next turn. Whether it was
// woken or came round by itself does not show in what is stored, so
// storetest cannot tell; here the sequencer is refused its lease, which
// it asks for each time it wakes and otherwise once a second, and each
// notice published must have it ask again: twenty times in well under
// the twenty seconds its own turns would take.
func TestANoticeOfACommitWakesTheSequencer(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		hub, leases := &coordtest.Hub{}, &refusing{}
		migrated(t, d)
		s := d.open(urdrsql.WithSignal(hub), urdrsql.WithLeases(leases))
		notices := listen(t, s)
		eventually(t, "the sequencer asks for its lease", func() bool { return leases.asked.Load() > 0 })
		const rounds = 20
		start := time.Now()
		for range rounds {
			asked := leases.asked.Load()
			if err := hub.Publish(t.Context(), coord.NoticeCommitted); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the sequencer asks for its lease again", func() bool { return leases.asked.Load() > asked })
		}
		if took := time.Since(start); took > rounds*time.Second/2 {
			t.Errorf("the sequencer asked for its lease %d times in %v: it was not woken by the notices, and came round by itself", rounds, took)
		}
		// Listen passes none of them on.
		for {
			select {
			case n := <-notices:
				if n == coord.NoticeCommitted {
					t.Fatal("Listen told of NoticeCommitted")
				}
				continue
			default:
			}
			break
		}
	})
}

// The sequencer's rounds that number events have a span, "urdr.sequence":
// a trace of its own (Listen's context has no span here, as urdr's Run
// calls it), the child of the span the append was called in when the
// append numbered its own events, or under "urdr.sequence.bound", the
// move of the low watermark's bound. With no Signal nothing is published
// or brought, so no notice has a span.
func TestTheSequencersRoundIsTraced(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		spans := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
		s := migrated(t, d)
		s.Trace(tp)
		// The process sequences events while it listens.
		listening := make(chan struct{})
		var once sync.Once
		done := make(chan error, 1)
		go func() {
			done <- s.Listen(ctx, func(coord.Notice) { once.Do(func() { close(listening) }) })
		}()
		defer func() {
			cancel()
			<-done
		}()
		select {
		case <-listening:
		case err := <-done:
			done <- err
			t.Fatalf("Listen returned %v before it was listening", err)
		}
		// Appended in a span, as a command's events are.
		cctx, command := tp.Tracer("test").Start(ctx, "command")
		_, err := s.Append(cctx, write("a", 0), store.Inline{})
		command.End()
		if err != nil {
			t.Fatal(err)
		}
		// Read as a follower reads: once sequenced.
		for {
			records, _, err := s.ReadAfter(ctx, 0, 10)
			if err != nil {
				t.Fatal(err)
			}
			if len(records) == 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		started := spans.Started()
		var numbered int64
		for _, span := range started {
			switch span.Name() {
			case "urdr.sequence":
				if span.Status().Code == codes.Error {
					t.Errorf("urdr.sequence failed: %s", span.Status().Description)
				}
				for _, a := range span.Attributes() {
					if a.Key == "urdr.events" {
						numbered += a.Value.AsInt64()
					}
				}
				parent := span.Parent()
				if !parent.IsValid() || parent.SpanID() == command.SpanContext().SpanID() {
					continue
				}
				under := slices.IndexFunc(started, func(p sdktrace.ReadWriteSpan) bool {
					return p.SpanContext().SpanID() == parent.SpanID()
				})
				if under < 0 || started[under].Name() != "urdr.sequence.bound" {
					t.Errorf("a urdr.sequence span is neither a root, nor the append's child, nor under urdr.sequence.bound: its parent is %v", parent.SpanID())
				}
			case "urdr.notify", "urdr.notified":
				t.Errorf("a %s span without a Signal", span.Name())
			}
		}
		if numbered != 1 {
			t.Errorf("the urdr.sequence spans numbered %d events, want the one appended", numbered)
		}
	})
}

// A reactor under one of the store's Leases holds no lock of the
// database while it reacts, and another process that failed on the same
// event reports its failure just as the first records the event: the
// two take turns, so that the failure is not left recorded for an event
// the reactor has passed. The test holds the first's recording back, on
// the lock of the position's row, to have the report arrive in the
// middle of it.
func TestAFailureReportedWhileALeasedReactRecordsIsNotLeftBehind(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		first := migrated(t, d, appliedTable)
		appendOne(t, first, "a", 0)
		appendOne(t, first, "a", 1)
		for _, writes := range []bool{false, true} {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			reactor := fmt.Sprintf("racer-%v", writes)
			leases := urdrsql.WithLeases(&coordtest.SharedLeases{})
			a, b := d.open(leases), d.open(leases)
			log := readAll(t, a, 0)
			// The position has its row, which the test locks.
			if _, done, _, _, err := a.React(ctx, reactor, reactor, 1, func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				return 1, nil, nil
			}); err != nil || done != 1 {
				t.Fatalf("React of one event: done with %d, %v", done, err)
			}
			row, err := a.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = row.Rollback() }()
			if _, err := row.ExecContext(ctx, d.rebind(`SELECT name FROM urdr_projections WHERE name = ? FOR UPDATE`), reactor); err != nil {
				t.Fatal(err)
			}

			reacted := make(chan struct{})
			recorded := make(chan error, 1)
			go func() {
				_, _, _, _, err := b.React(ctx, reactor, reactor, 100, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
					defer close(reacted)
					if !writes {
						return len(records), nil, nil
					}
					return len(records), func(ctx context.Context, tx *sql.Tx) error { return apply(d)(ctx, tx, records) }, nil
				})
				recorded <- err
			}()
			select {
			case <-reacted:
			case err := <-recorded:
				t.Fatalf("React returned %v before it reacted", err)
			case <-time.After(20 * time.Second):
				t.Fatal("React did not react to the events")
			}
			// The recording waits for the row.
			select {
			case err := <-recorded:
				t.Fatalf("React recorded while the position's row was locked: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			reported := make(chan error, 1)
			go func() {
				_, _, err := a.ReportFailure(ctx, reactor, store.Failure{Name: reactor, Position: log[1], Error: "boom"})
				reported <- err
			}()
			// Time for the report to be made, if nothing makes it wait.
			time.Sleep(300 * time.Millisecond)
			if err := row.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := <-recorded; err != nil {
				t.Fatalf("React: %v", err)
			}
			if err := <-reported; err != nil {
				t.Fatalf("ReportFailure: %v", err)
			}
			if ok, err := a.Reached(ctx, reactor, log[1]); err != nil || !ok {
				t.Fatalf("the reactor has not passed the event: %v, %v", ok, err)
			}
			failures, err := a.Failures(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range failures {
				if f.Name == reactor {
					t.Errorf("the reactor is recorded as failing (%+v) on an event it has passed", f)
				}
			}
		}
	})
}

// A claim waits for no row that is not its own to claim: neither a
// request another transaction is making for another name, nor a pending
// one a session keeps locked, as one that went away inside a claim does
// until the database ends it. The requests behind that one are claimed,
// and it is once its lock is gone.
func TestAClaimDoesNotWaitForWhatOtherSessionsLocked(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		s := migrated(t, d)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		request := func(name string) uint64 {
			t.Helper()
			id, err := s.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: name})
			if err != nil {
				t.Fatal(err)
			}
			return id
		}
		claim := func(want ...uint64) {
			t.Helper()
			began := time.Now()
			claimed, err := d.open().ClaimRequests(ctx, []string{"p"}, 2)
			if err != nil {
				t.Fatalf("ClaimRequests: %v", err)
			}
			var got []uint64
			for _, r := range claimed {
				got = append(got, r.ID)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("claimed %v, want %v", got, want)
			}
			if took := time.Since(began); took > 10*time.Second {
				t.Fatalf("the claim took %v", took)
			}
		}

		making, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = making.Rollback() }()
		if _, err := making.ExecContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at) VALUES ('rebuild', 'q', 0, '', 0)`); err != nil {
			t.Fatal(err)
		}
		claim()

		first, second := request("p"), request("p")
		gone, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = gone.Rollback() }()
		var id uint64
		if err := gone.QueryRowContext(ctx, d.rebind(`SELECT id FROM urdr_requests WHERE id = ? FOR UPDATE`), first).Scan(&id); err != nil {
			t.Fatal(err)
		}
		claim(second)
		claim()
		if err := gone.Rollback(); err != nil {
			t.Fatal(err)
		}
		claim(first)
	})
}
