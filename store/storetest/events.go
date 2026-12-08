package storetest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/mashiro/urdr/store"
)

var databaseTests = map[string]func(*env){
	// Migrate runs again, and from several processes at once, and runs
	// what it is given in its transaction.
	"MigrateRunsRepeatedlyAndConcurrently": func(e *env) {
		var wg sync.WaitGroup
		errs := make([]error, 3)
		for i := range errs {
			s := e.h.Open()
			wg.Go(func() {
				errs[i] = s.Migrate(e.ctx, func(ctx context.Context, tx *sql.Tx) error {
					return see(ctx, tx, "migrated", uint64(i))
				})
			})
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				e.Fatalf("Migrate: %v", err)
			}
		}
		if got := e.seen("migrated"); len(got) != len(errs) {
			e.Errorf("what Migrate was given ran %d times in %d calls", len(got), len(errs))
		}
		e.append("1", 0, 1)
		if err := e.h.Open().Migrate(e.ctx, nil); err != nil {
			e.Fatalf("Migrate on a database with events: %v", err)
		}
		e.readable(1)
	},

	// InTransaction is true only for a context carrying a transaction
	// of the adapter's not committed yet: what a call with it reads
	// includes that transaction's writes.
	"InTransactionMeansReadingWhatIsNotCommitted": func(e *env) {
		if e.s.InTransaction(e.ctx) {
			e.Fatalf("InTransaction is true for a context carrying no transaction")
		}
		e.append("1", 0, 1)
		_, err := e.s.Append(e.ctx, events("1", 1, 1), store.Inline{Tx: func(ctx context.Context, _ *sql.Tx, _ []store.Record) error {
			n := 0
			for _, err := range e.s.Load(ctx, ref("1"), store.Range{}) {
				if err != nil {
					return err
				}
				n++
			}
			if in := e.s.InTransaction(ctx); in != (n == 2) {
				e.Errorf("in an append's transaction, InTransaction = %v, and a read finds %d events", in, n)
			}
			return nil
		}})
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
	},

	// What Migrate is given fails: nothing it wrote is kept.
	"MigrateRollsBackWhatFails": func(e *env) {
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx *sql.Tx) error {
			if err := see(ctx, tx, "migrated", 1); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Migrate = %v, want the error of what it ran", err)
		}
		if got := e.seen("migrated"); len(got) != 0 {
			e.Errorf("a failed Migrate left %v written", got)
		}
	},

	// The database is reached through database/sql, and the adapter
	// tells a duplicate unique value from other errors.
	"IsUniqueViolation": func(e *env) {
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		_, err := e.s.DB().ExecContext(e.ctx, `INSERT INTO storetest_once (id) VALUES (1)`)
		if err == nil || !e.s.IsUniqueViolation(err) {
			e.Errorf("IsUniqueViolation(%v) = false for a duplicate key", err)
		}
		if e.s.IsTransient(err) {
			e.Errorf("IsTransient(%v) = true for a duplicate key, which doing again does not cure", err)
		}
		_, err = e.s.DB().ExecContext(e.ctx, `SELECT * FROM storetest_no_such_table`)
		if err == nil || e.s.IsUniqueViolation(err) {
			e.Errorf("IsUniqueViolation(%v) = true for a missing table", err)
		}
		for _, err := range []error{nil, errors.New("the handler's own"), context.Canceled} {
			if e.s.IsUniqueViolation(err) || e.s.IsTransient(err) {
				e.Errorf("IsUniqueViolation or IsTransient is true for %v", err)
			}
		}
	},

	// Trace sends the spans of the rounds that read events to the
	// provider, and a round that finds nothing to do leaves none.
	"TraceGetsTheRoundsThatReadEvents": func(e *env) {
		spans := &recorder{}
		s := e.h.Open()
		s.Trace(spans)
		react := func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			return len(rs), nil, nil
		}
		for range 3 {
			if _, _, err := s.Advance(e.ctx, "ledger", 10, false, versionless(none)); err != nil {
				e.Fatalf("Advance: %v", err)
			}
			if _, _, _, _, err := s.React(e.ctx, "mailer", "mailer", 10, react); err != nil {
				e.Fatalf("React: %v", err)
			}
		}
		if got := spans.names(); len(got) != 0 {
			e.Errorf("rounds with nothing to read left the spans %q", got)
		}
		e.log(1)
		if n, _, err := s.Advance(e.ctx, "ledger", 10, false, versionless(none)); err != nil || n != 1 {
			e.Fatalf("Advance = %d, %v", n, err)
		}
		advanced := len(spans.names())
		if advanced == 0 {
			e.Error("a projection's round that read an event left no span")
		}
		if _, done, _, _, err := s.React(e.ctx, "mailer", "mailer", 10, react); err != nil || done != 1 {
			e.Fatalf("React = done %d, %v", done, err)
		}
		if len(spans.names()) == advanced {
			e.Error("a reactor's round that read an event left no span")
		}
	},
}

// recorder is a tracer provider that keeps the names of the spans
// started with its tracers.
type recorder struct {
	noop.TracerProvider
	mu      sync.Mutex
	started []string
}

func (r *recorder) Tracer(string, ...trace.TracerOption) trace.Tracer { return recordingTracer{r: r} }

func (r *recorder) names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.started)
}

type recordingTracer struct {
	noop.Tracer
	r *recorder
}

func (t recordingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.r.mu.Lock()
	t.r.started = append(t.r.started, name)
	t.r.mu.Unlock()
	return t.Tracer.Start(ctx, name, opts...)
}

// keyed gives the append the command's key, as urdr does: with the
// command's streams, whose versions Append records.
func keyed(a store.Append, key string) store.Append {
	o := &store.Outcome{Key: key, Command: "x.v1.Do"}
	for _, w := range a.Writes {
		o.Streams = append(o.Streams, store.StreamVersion{Stream: w.Stream})
	}
	a.Outcome = o
	return a
}

var eventsTests = map[string]func(*env){
	// Append gives the events the versions after the expected one and
	// positions that grow, and stores what they came with.
	"AppendStoresTheEvents": func(e *env) {
		before := time.Now().Add(-time.Minute)
		a := store.Append{
			Writes: []store.Write{{Stream: ref("1"), Events: []store.NewEvent{
				{Case: "opened", Data: []byte("first")},
				{Case: "deposited", Data: []byte{}},
			}}},
			TraceContext: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			Metadata: store.Metadata{Command: "x.v1.Open", RunID: "run", Origin: store.Origin{
				CausedBy: 7, CorrelationID: "corr", Actor: "alice"}},
		}
		var inlined []store.Record
		records, err := e.s.Append(e.ctx, a, store.Inline{Tx: func(_ context.Context, _ *sql.Tx, rs []store.Record) error {
			inlined = slices.Clone(rs)
			return nil
		}})
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if len(records) != 2 || len(inlined) != 2 {
			e.Fatalf("Append returned %d records and passed %d to inline, want 2 and 2", len(records), len(inlined))
		}
		check := func(what string, got []store.Record, dataOnly bool) {
			e.Helper()
			if len(got) != 2 {
				e.Fatalf("%s: %d events, want 2", what, len(got))
			}
			for i, r := range got {
				want := a.Writes[0].Events[i]
				if r.Stream != ref("1") || r.Version != uint64(i+1) || string(r.Data) != string(want.Data) {
					e.Errorf("%s: event %d is %+v, want version %d of account-1 with data %q", what, i, r, i+1, want.Data)
				}
				if dataOnly {
					continue
				}
				if r.Case != want.Case || r.TraceContext != a.TraceContext || r.Metadata != a.Metadata {
					e.Errorf("%s: event %d is %+v, want the case, trace context and metadata it was appended with", what, i, r)
				}
				if r.Position != records[i].Position || r.Position == 0 {
					e.Errorf("%s: event %d is at %d, want %d", what, i, r.Position, records[i].Position)
				}
				if r.RecordedAt.Before(before) || r.RecordedAt.After(time.Now().Add(time.Minute)) {
					e.Errorf("%s: event %d was recorded at %v, want now", what, i, r.RecordedAt)
				}
			}
		}
		check("Append", records, false)
		check("inline", inlined, false)
		if records[0].Position >= records[1].Position {
			e.Errorf("positions %d and %d do not grow", records[0].Position, records[1].Position)
		}
		loaded, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{}))
		if err != nil {
			e.Fatalf("Load: %v", err)
		}
		check("Load", loaded, false)
		dataOnly, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{DataOnly: true}))
		if err != nil {
			e.Fatalf("Load: %v", err)
		}
		check("Load of the data only", dataOnly, true)
		for i := range records {
			r, err := e.s.Event(e.ctx, records[i].Position)
			if err != nil {
				e.Fatalf("Event(%d): %v", records[i].Position, err)
			}
			check("Event", append(slices.Clone(records[:i]), append([]store.Record{r}, records[i+1:]...)...), false)
		}
		check("ReadAfter", e.readable(2), false)
		if _, err := e.s.Event(e.ctx, records[1].Position+1000); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("Event at a position no event has = %v, want ErrUnknownPosition", err)
		}
		// Another stream of the same id, and another id, are other streams.
		if got, err := store.Collect(e.s.Load(e.ctx, store.StreamRef{Type: "savings", ID: "1"}, store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("Load of another stream type = %v, %v; want nothing", got, err)
		}
	},

	// An event is appended only at the version after the one the command
	// decided on.
	"AppendRefusesAStreamThatMovedOn": func(e *env) {
		e.append("1", 0, 2)
		for _, expected := range []uint64{0, 1} {
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), store.Inline{}); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("Append after version %d of a stream at 2 = %v, want ErrVersionConflict", expected, err)
			}
		}
		e.append("1", 2, 1)
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 3 {
			e.Errorf("the stream has %d events, %v; want 3", len(got), err)
		}
	},

	// Of the processes that append to a stream at one version at once,
	// one does.
	"OneOfConcurrentAppendsWins": func(e *env) {
		const writers, rounds = 8, 5
		stores := []store.Store{e.s, e.h.Open()}
		for round := range uint64(rounds) {
			var wg sync.WaitGroup
			errs := make([]error, writers)
			for i := range writers {
				wg.Go(func() {
					_, errs[i] = stores[i%len(stores)].Append(e.ctx, events("1", round, 1), store.Inline{Tx: seeRecords(fmt.Sprintf("writer-%d", i))})
				})
			}
			wg.Wait()
			won := 0
			for _, err := range errs {
				switch {
				case err == nil:
					won++
				case !errors.Is(err, store.ErrVersionConflict):
					e.Errorf("a losing Append = %v, want ErrVersionConflict", err)
				}
			}
			if won != 1 {
				e.Fatalf("%d of %d appends after version %d succeeded, want 1", won, writers, round)
			}
		}
		got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{}))
		if err != nil || len(got) != rounds {
			e.Fatalf("the stream has %d events, %v; want %d", len(got), err, rounds)
		}
		// What the losers' inline handlers wrote went with their events.
		if n := e.count(`SELECT count(*) FROM storetest_seen`); n != rounds {
			e.Errorf("the inline handlers left %d rows, want the %d winners'", n, rounds)
		}
	},

	// What inline writes is stored with the events or not at all.
	"InlineIsInTheAppendsTransaction": func(e *env) {
		unlucky := errors.New("unlucky")
		_, err := e.s.Append(e.ctx, events("1", 0, 2), store.Inline{Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record) error {
			if err := see(ctx, tx, "inline", positions(rs)...); err != nil {
				return err
			}
			return unlucky
		}})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Append = %v, want inline's error as it is", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("after inline failed the stream has %d events, %v; want none", len(got), err)
		}
		if got := e.seen("inline"); len(got) != 0 {
			e.Errorf("after inline failed its rows are kept: %v", got)
		}
		records, err := e.s.Append(e.ctx, events("1", 0, 2), store.Inline{Tx: seeRecords("inline")})
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if got := e.seen("inline"); !slices.Equal(got, positions(records)) {
			e.Errorf("inline wrote %v, want the events' positions %v", got, positions(records))
		}
		// A duplicate unique value in inline is told as one.
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		_, err = e.s.Append(e.ctx, events("1", 2, 1), store.Inline{Tx: func(ctx context.Context, tx *sql.Tx, _ []store.Record) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO storetest_once (id) VALUES (1)`)
			return err
		}})
		if err == nil || !e.s.IsUniqueViolation(err) {
			e.Errorf("Append whose inline breaks a unique key = %v, want an error IsUniqueViolation tells", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 2 {
			e.Errorf("the stream has %d events, %v; want 2", len(got), err)
		}
	},

	// The statements inline queues run after the events, in order, before
	// inline.Tx, and are stored with the events or not at all: a statement
	// that fails, or Queue failing, stores nothing, and a refused append
	// runs none of them.
	"QueuedStatementsAreInTheAppendsTransaction": func(e *env) {
		var queued []store.Record
		in := store.Inline{
			Queue: func(_ context.Context, rs []store.Record) ([]store.Statement, error) {
				queued = slices.Clone(rs)
				return queueSee("queued", nil, positions(rs)...), nil
			},
			// It sees the statements' rows, and writes after them.
			Tx: func(ctx context.Context, tx *sql.Tx, rs []store.Record) error {
				var n int
				if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM storetest_seen WHERE tag = 'queued'`).Scan(&n); err != nil {
					return err
				}
				if n != len(rs) {
					return fmt.Errorf("inline.Tx sees %d of the queued statements' rows, want %d", n, len(rs))
				}
				return see(ctx, tx, "queued", 0)
			},
		}
		records, err := e.s.Append(e.ctx, keyed(events("1", 0, 2), "app/queued"), in)
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if len(queued) != 2 || !slices.EqualFunc(queued, records, func(a, b store.Record) bool {
			return a.Stream == b.Stream && a.Version == b.Version && a.Position == b.Position && a.RecordedAt.Equal(b.RecordedAt) && a.Case == b.Case
		}) {
			e.Errorf("Queue was passed %+v, want the records Append returns, %+v", queued, records)
		}
		if got, want := e.seen("queued"), append(positions(records), 0); !slices.Equal(got, want) {
			e.Errorf("the rows are %v, want the queued statements' %v then inline.Tx's", got, want)
		}
		// Queued statements alone, as an adapter may send them with the
		// events.
		records, err = e.s.Append(e.ctx, events("2", 0, 3), queueRecords("alone"))
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if got := e.seen("alone"); !slices.Equal(got, positions(records)) {
			e.Errorf("the queued statements wrote %v, want the events' positions %v in order", got, positions(records))
		}

		// A statement that fails, after one that did not: its error as its
		// Err makes it, and nothing stored, the outcome neither.
		failed := errors.New("the projection failed")
		fail := func(err error) error { return fmt.Errorf("%w: %w", failed, err) }
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		for name, bad := range map[string]string{
			"a unique violation": `INSERT INTO storetest_once (id) VALUES (1)`,
			"no such table":      `INSERT INTO storetest_no_such_table (id) VALUES (1)`,
		} {
			_, err := e.s.Append(e.ctx, keyed(events("3", 0, 1), "app/bad"), store.Inline{
				Queue: func(_ context.Context, rs []store.Record) ([]store.Statement, error) {
					return append(queueSee("bad", fail, positions(rs)...), store.Statement{Query: bad, Fail: fail}), nil
				}})
			if !errors.Is(err, failed) {
				e.Errorf("Append whose queued statement fails on %s = %v, want the error the statement's Err makes", name, err)
			}
			if name == "a unique violation" && !e.s.IsUniqueViolation(err) {
				e.Errorf("Append whose queued statement breaks a unique key = %v, want an error IsUniqueViolation tells", err)
			}
		}
		// Queue failing: its error as it is.
		_, err = e.s.Append(e.ctx, keyed(events("3", 0, 1), "app/bad"), store.Inline{
			Queue: func(context.Context, []store.Record) ([]store.Statement, error) { return nil, failed }})
		if !errors.Is(err, failed) {
			e.Errorf("Append whose Queue fails = %v, want its error", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("3"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("after a queued statement failed the stream has %d events, %v; want none", len(got), err)
		}
		if got := e.seen("bad"); len(got) != 0 {
			e.Errorf("after a queued statement failed the ones before it are kept: %v", got)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/bad", 0); err != nil || ok {
			e.Errorf("Outcome of an append whose statement failed = %v, %v; want none", ok, err)
		}

		// A refused append runs none of them: a stream moved on, a key
		// recorded, a stream deleted.
		e.append("deleted", 0, 1)
		if err := e.s.Delete(e.ctx, ref("deleted"), nil); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		for want, a := range map[error]store.Append{
			store.ErrVersionConflict:  events("1", 0, 1),
			store.ErrDuplicateCommand: keyed(events("4", 0, 1), "app/queued"),
			store.ErrDeleted:          events("deleted", 1, 1),
		} {
			if _, err := e.s.Append(e.ctx, a, queueRecords("refused")); !errors.Is(err, want) {
				e.Errorf("Append = %v, want %v", err, want)
			}
		}
		if got := e.seen("refused"); len(got) != 0 {
			e.Errorf("refused appends ran their queued statements: %v", got)
		}
	},

	// A command on two streams appends to both or to neither, and its
	// records come in the order of its writes.
	"AppendToSeveralStreamsIsAtomic": func(e *env) {
		e.append("b", 0, 1)
		two := func(a, b uint64) store.Append {
			return store.Append{Writes: []store.Write{
				{Stream: ref("z"), Expected: a, Events: []store.NewEvent{{Case: "withdrawn", Data: []byte{1}}}},
				{Stream: ref("b"), Expected: b, Events: []store.NewEvent{{Case: "deposited", Data: []byte{2}}, {Case: "deposited", Data: []byte{3}}}},
			}}
		}
		if _, err := e.s.Append(e.ctx, two(0, 0), store.Inline{}); !errors.Is(err, store.ErrVersionConflict) {
			e.Fatalf("Append with one stream moved on = %v, want ErrVersionConflict", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("z"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("the other stream has %d events, %v; want none", len(got), err)
		}
		records, err := e.s.Append(e.ctx, two(0, 1), store.Inline{})
		if err != nil || len(records) != 3 {
			e.Fatalf("Append = %v, %v; want 3 records", records, err)
		}
		if records[0].Stream != ref("z") || records[0].Version != 1 || records[1].Stream != ref("b") || records[1].Version != 2 || records[2].Version != 3 {
			e.Errorf("records = %+v, want z's event then b's two, in the order of the writes", records)
		}
		if records[1].Position >= records[2].Position {
			e.Errorf("the positions of a write's events, %d and %d, do not grow", records[1].Position, records[2].Position)
		}
		// A write with no event appends nothing and still checks the
		// stream.
		none2 := store.Append{Writes: []store.Write{{Stream: ref("z"), Expected: 1}}}
		var passed []store.Record
		if rs, err := e.s.Append(e.ctx, none2, store.Inline{Tx: func(_ context.Context, _ *sql.Tx, rs []store.Record) error {
			passed = rs
			return nil
		}}); err != nil || len(rs) != 0 || len(passed) != 0 {
			e.Errorf("Append of no event = %v, %v (inline got %v); want nothing", rs, err, passed)
		}
	},

	// A command's key is recorded once, with what it decided.
	"ACommandsOutcomeIsRecordedOnce": func(e *env) {
		records, err := e.s.Append(e.ctx, keyed(events("1", 0, 2), "app/k"), store.Inline{})
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		o, ok, err := e.s.Outcome(e.ctx, "app/k", 0)
		if err != nil || !ok {
			e.Fatalf("Outcome = %v, %v", ok, err)
		}
		if o.Key != "app/k" || o.Command != "x.v1.Do" || o.Position != records[1].Position || len(o.Rejection) != 0 ||
			len(o.Streams) != 1 || o.Streams[0] != (store.StreamVersion{Stream: ref("1"), Version: 2}) {
			e.Errorf("outcome = %+v, want the command's stream at version 2 and its last event's position %d", o, records[1].Position)
		}
		// Sent again, on the stream as it is now, at a version it has
		// moved on from (the key is found taken first, so that urdr
		// replays the outcome rather than deciding again), or on another.
		for _, again := range []store.Append{events("1", 2, 1), events("1", 0, 1), events("2", 0, 1)} {
			if _, err := e.s.Append(e.ctx, keyed(again, "app/k"), store.Inline{Tx: seeRecords("again")}); !errors.Is(err, store.ErrDuplicateCommand) {
				e.Errorf("Append with a recorded key = %v, want ErrDuplicateCommand", err)
			}
		}
		if err := e.s.Reject(e.ctx, store.Outcome{Key: "app/k", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: []byte{8, 9}}, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject with a recorded key = %v, want ErrDuplicateCommand", err)
		}
		if n := len(e.readable(2)); n != 2 || len(e.seen("again")) != 0 {
			e.Errorf("the repeats left %d events and %d inline rows, want the first's 2 and none", n, len(e.seen("again")))
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/other", 0); err != nil || ok {
			e.Errorf("Outcome of a key not recorded = %v, %v", ok, err)
		}
		// An append that fails records no outcome: the command runs again.
		if _, err := e.s.Append(e.ctx, keyed(events("1", 0, 1), "app/stale"), store.Inline{}); !errors.Is(err, store.ErrVersionConflict) {
			e.Fatalf("Append = %v, want ErrVersionConflict", err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/stale", 0); err != nil || ok {
			e.Errorf("Outcome of an append that failed = %v, %v; want none", ok, err)
		}

		// A command on two streams (urdr.NewCommand2) that appends to
		// one of them only: the outcome has both, in the command's order,
		// each at its version after the command.
		e.append("second", 0, 1)
		pair := events("the-first", 0, 2)
		pair.Writes = append(pair.Writes, store.Write{Stream: ref("second"), Expected: 1})
		records, err = e.s.Append(e.ctx, keyed(pair, "app/pair"), store.Inline{})
		if err != nil || len(records) != 2 {
			e.Fatalf("Append of a command on two streams = %v, %v; want its 2 events", records, err)
		}
		want := []store.StreamVersion{{Stream: ref("the-first"), Version: 2}, {Stream: ref("second"), Version: 1}}
		o, ok, err = e.s.Outcome(e.ctx, "app/pair", 0)
		if err != nil || !ok || !slices.Equal(o.Streams, want) || o.Position != records[1].Position || len(o.Rejection) != 0 {
			e.Errorf("outcome of a command on two streams = %+v, %v, %v; want the streams %+v and its last event's position %d", o, ok, err, want, records[1].Position)
		}
		// And one that appends to both.
		both := events("the-first", 2, 1)
		both.Writes = append(both.Writes, events("second", 1, 2).Writes...)
		records, err = e.s.Append(e.ctx, keyed(both, "app/both"), store.Inline{})
		if err != nil || len(records) != 3 {
			e.Fatalf("Append to two streams = %v, %v; want its 3 events", records, err)
		}
		want = []store.StreamVersion{{Stream: ref("the-first"), Version: 3}, {Stream: ref("second"), Version: 3}}
		o, ok, err = e.s.Outcome(e.ctx, "app/both", 0)
		// The streams' events are in the log in the order the adapter
		// wrote them, which need not be the command's.
		last := slices.Max(positions(records))
		if err != nil || !ok || !slices.Equal(o.Streams, want) || o.Position != last {
			e.Errorf("outcome of an append to two streams = %+v, %v, %v; want the streams %+v and its last event's position %d", o, ok, err, want, last)
		}
		if _, err := e.s.Append(e.ctx, keyed(pair, "app/pair"), store.Inline{}); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Append of the command on two streams again = %v, want ErrDuplicateCommand", err)
		}
	},

	// A rejection is recorded with its status, once.
	"ARejectionIsRecordedOnce": func(e *env) {
		// Binary google.rpc.Status with code 9 and message "no".
		rejection := []byte{8, 9, 18, 2, 110, 111}
		o := store.Outcome{Key: "app/r", Command: "x.v1.Withdraw", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: rejection}
		if err := e.s.Reject(e.ctx, o, 0); err != nil {
			e.Fatalf("Reject: %v", err)
		}
		if err := e.s.Reject(e.ctx, o, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject again = %v, want ErrDuplicateCommand", err)
		}
		got, ok, err := e.s.Outcome(e.ctx, "app/r", 0)
		if err != nil || !ok || string(got.Rejection) != string(rejection) || got.Command != o.Command || got.Position != 0 ||
			len(got.Streams) != 1 || got.Streams[0] != o.Streams[0] {
			e.Errorf("outcome = %+v, %v, %v; want the rejection", got, ok, err)
		}
		if _, err := e.s.Append(e.ctx, keyed(events("1", 0, 1), "app/r"), store.Inline{}); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Append with a rejected key = %v, want ErrDuplicateCommand", err)
		}
		// A rejected command on two streams has both, in its order.
		two := store.Outcome{Key: "app/r2", Command: "x.v1.Transfer", Rejection: rejection,
			Streams: []store.StreamVersion{{Stream: ref("the-first")}, {Stream: ref("second")}}}
		if err := e.s.Reject(e.ctx, two, 0); err != nil {
			e.Fatalf("Reject of a command on two streams: %v", err)
		}
		got, ok, err = e.s.Outcome(e.ctx, "app/r2", 0)
		if err != nil || !ok || string(got.Rejection) != string(rejection) || got.Position != 0 || !slices.Equal(got.Streams, two.Streams) {
			e.Errorf("outcome = %+v, %v, %v; want the rejection with its two streams %+v", got, ok, err, two.Streams)
		}
		if err := e.s.Reject(e.ctx, two, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject of a command on two streams again = %v, want ErrDuplicateCommand", err)
		}
	},

	// Of the processes that run a command with one key at once, on
	// streams of their own, one records it.
	"OneOfConcurrentCommandsWithAKeyWins": func(e *env) {
		const writers = 8
		stores := []store.Store{e.s, e.h.Open()}
		var wg sync.WaitGroup
		errs := make([]error, writers)
		for i := range writers {
			wg.Go(func() {
				if i == 0 {
					errs[i] = stores[0].Reject(e.ctx, store.Outcome{Key: "app/k", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("0")}}, Rejection: []byte{8, 9}}, 0)
					return
				}
				_, errs[i] = stores[i%len(stores)].Append(e.ctx, keyed(events(fmt.Sprint(i), 0, 1), "app/k"), store.Inline{})
			})
		}
		wg.Wait()
		won := 0
		for _, err := range errs {
			switch {
			case err == nil:
				won++
			case !errors.Is(err, store.ErrDuplicateCommand):
				e.Errorf("a losing command = %v, want ErrDuplicateCommand", err)
			}
		}
		if won != 1 {
			e.Fatalf("%d of %d commands with one key were recorded, want 1", won, writers)
		}
		o, ok, err := e.s.Outcome(e.ctx, "app/k", 0)
		if err != nil || !ok {
			e.Fatalf("Outcome = %v, %v", ok, err)
		}
		want := 1
		if len(o.Rejection) > 0 {
			want = 0
		}
		streams, err := e.s.Streams(e.ctx, store.StreamFilter{Type: "account"})
		if err != nil || len(streams) != want {
			e.Errorf("%d streams have events, %v; want %d, the winner's", len(streams), err, want)
		}
	},

	// An outcome older than the retention is not one, and Purge deletes
	// it.
	"OutcomesLastForTheRetention": func(e *env) {
		a := keyed(events("1", 0, 1), "app/old")
		a.Retention = time.Hour
		if _, err := e.s.Append(e.ctx, a, store.Inline{}); err != nil {
			e.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		if _, ok, err := e.s.Outcome(e.ctx, "app/old", time.Hour); err != nil || !ok {
			e.Errorf("Outcome within the retention = %v, %v", ok, err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/old", 10*time.Millisecond); err != nil || ok {
			e.Errorf("Outcome older than the retention = %v, %v; want none", ok, err)
		}
		// A key whose outcome is older than the retention is free again.
		again := keyed(events("1", 1, 1), "app/old")
		again.Retention = 10 * time.Millisecond
		if _, err := e.s.Append(e.ctx, again, store.Inline{}); err != nil {
			e.Errorf("Append with a key older than the retention = %v", err)
		}
		if err := e.s.Reject(e.ctx, store.Outcome{Key: "app/new", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: []byte{8, 9}}, 0); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Purge(e.ctx, time.Hour); err != nil {
			e.Fatalf("Purge: %v", err)
		}
		for _, key := range []string{"app/old", "app/new"} {
			if _, ok, err := e.s.Outcome(e.ctx, key, 0); err != nil || !ok {
				e.Errorf("Outcome of %s after purging what is older than an hour = %v, %v", key, ok, err)
			}
		}
		time.Sleep(50 * time.Millisecond)
		if err := e.s.Purge(e.ctx, 10*time.Millisecond); err != nil {
			e.Fatalf("Purge: %v", err)
		}
		for _, key := range []string{"app/old", "app/new"} {
			if _, ok, err := e.s.Outcome(e.ctx, key, 0); err != nil || ok {
				e.Errorf("Outcome of %s after purging = %v, %v; want none", key, ok, err)
			}
		}
	},

	// Load returns the versions of the range, oldest or newest first.
	"LoadReadsTheRange": func(e *env) {
		e.append("1", 0, 5)
		e.append("2", 0, 1)
		versions := func(r store.Range) []uint64 {
			e.Helper()
			var out []uint64
			for rec, err := range e.s.Load(e.ctx, ref("1"), r) {
				if err != nil {
					e.Fatalf("Load(%+v): %v", r, err)
				}
				out = append(out, rec.Version)
			}
			return out
		}
		for _, c := range []struct {
			r    store.Range
			want []uint64
		}{
			{store.Range{}, []uint64{1, 2, 3, 4, 5}},
			{store.Range{After: 2}, []uint64{3, 4, 5}},
			{store.Range{Before: 3}, []uint64{1, 2}},
			{store.Range{After: 1, Before: 5}, []uint64{2, 3, 4}},
			{store.Range{Limit: 2}, []uint64{1, 2}},
			{store.Range{After: 1, Limit: 2}, []uint64{2, 3}},
			{store.Range{Newest: true}, []uint64{5, 4, 3, 2, 1}},
			{store.Range{Newest: true, Limit: 2}, []uint64{5, 4}},
			{store.Range{Newest: true, Before: 4, Limit: 2}, []uint64{3, 2}},
			{store.Range{After: 5}, nil},
			{store.Range{After: 1 << 63}, nil},
			{store.Range{Before: 1 << 63}, []uint64{1, 2, 3, 4, 5}},
			{store.Range{After: 3, DataOnly: true}, []uint64{4, 5}},
		} {
			if got := versions(c.r); !slices.Equal(got, c.want) {
				e.Errorf("Load(%+v) = versions %v, want %v", c.r, got, c.want)
			}
		}
		// A loop that ends early gives its connection back: the store goes
		// on working, however many loops ended so.
		for range 64 {
			for _, err := range e.s.Load(e.ctx, ref("1"), store.Range{}) {
				if err != nil {
					e.Fatalf("Load: %v", err)
				}
				break
			}
		}
		e.append("1", 5, 1)
	},

	// Streams lists the streams of a type in the byte order of their ids.
	"StreamsListsTheStreamsOfAType": func(e *env) {
		ids := []string{"b", "a/2", "a/1", "A", "é", "a"}
		for _, id := range ids {
			e.append(id, 0, 1)
		}
		last := e.append("a/1", 1, 2)[1]
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "savings", ID: "a/3"},
			Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}}}}, store.Inline{}); err != nil {
			e.Fatal(err)
		}
		list := func(f store.StreamFilter) []string {
			e.Helper()
			f.Type = "account"
			infos, err := e.s.Streams(e.ctx, f)
			if err != nil {
				e.Fatalf("Streams(%+v): %v", f, err)
			}
			var out []string
			for _, info := range infos {
				if info.Stream.Type != "account" {
					e.Errorf("Streams(%+v) lists %v", f, info.Stream)
				}
				out = append(out, info.Stream.ID)
			}
			return out
		}
		for _, c := range []struct {
			f    store.StreamFilter
			want []string
		}{
			{store.StreamFilter{}, []string{"A", "a", "a/1", "a/2", "b", "é"}},
			{store.StreamFilter{Prefix: "a/"}, []string{"a/1", "a/2"}},
			{store.StreamFilter{Prefix: "a"}, []string{"a", "a/1", "a/2"}},
			{store.StreamFilter{After: "a/1"}, []string{"a/2", "b", "é"}},
			{store.StreamFilter{Limit: 2}, []string{"A", "a"}},
			{store.StreamFilter{Prefix: "a", After: "a", Limit: 1}, []string{"a/1"}},
			{store.StreamFilter{Prefix: "c"}, nil},
		} {
			if got := list(c.f); !slices.Equal(got, c.want) {
				e.Errorf("Streams(%+v) = %v, want %v", c.f, got, c.want)
			}
		}
		infos, err := e.s.Streams(e.ctx, store.StreamFilter{Type: "account", Prefix: "a/1"})
		if err != nil || len(infos) != 1 {
			e.Fatalf("Streams = %+v, %v", infos, err)
		}
		if infos[0].Version != 3 || !infos[0].UpdatedAt.Equal(last.RecordedAt) {
			e.Errorf("a/1 = %+v, want version 3, updated when its last event was stored (%v)", infos[0], last.RecordedAt)
		}
	},

	// A snapshot is kept for its state version, the latest stored.
	"SnapshotsAreKeptByStateVersion": func(e *env) {
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), "v1", 0); err != nil || ok {
			e.Fatalf("LoadSnapshot of none = %v, %v", ok, err)
		}
		save := func(stateVersion string, version uint64, data string) {
			e.Helper()
			if err := e.s.SaveSnapshot(e.ctx, ref("1"), stateVersion, store.Snapshot{Version: version, Data: []byte(data)}); err != nil {
				e.Fatalf("SaveSnapshot: %v", err)
			}
		}
		want := func(stateVersion string, upTo, version uint64, data string) {
			e.Helper()
			got, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), stateVersion, upTo)
			if err != nil {
				e.Fatalf("LoadSnapshot: %v", err)
			}
			if version == 0 {
				if ok {
					e.Errorf("LoadSnapshot(%s, up to %d) = %+v, want none", stateVersion, upTo, got)
				}
				return
			}
			if !ok || got.Version != version || string(got.Data) != data {
				e.Errorf("LoadSnapshot(%s, up to %d) = %+v, %v; want %q at version %d", stateVersion, upTo, got, ok, data, version)
			}
		}
		save("v1", 4, "four")
		want("v1", 0, 4, "four")
		want("v1", 4, 4, "four")
		want("v1", 3, 0, "")
		want("v2", 0, 0, "")
		// An earlier one does not replace it; a later one does.
		save("v1", 2, "two")
		want("v1", 0, 4, "four")
		save("v1", 6, "six")
		want("v1", 0, 6, "six")
		save("v2", 1, "other")
		want("v2", 0, 1, "other")
		want("v1", 0, 6, "six")
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("2"), "v1", 0); err != nil || ok {
			e.Errorf("LoadSnapshot of another stream = %v, %v", ok, err)
		}
	},

	// LoadFromSnapshot reads the latest snapshot for the state version at
	// or before upTo followed by the events after it, falling back to every
	// event when onSnapshot declines the snapshot.
	"LoadFromSnapshotReadsSnapshotAndEventsAfterIt": func(e *env) {
		e.append("1", 0, 5)
		collect := func(stateVersion string, upTo uint64, accept bool) (store.Snapshot, bool, []uint64) {
			e.Helper()
			var gotSnap store.Snapshot
			var hadSnap bool
			var versions []uint64
			for rec, err := range e.s.LoadFromSnapshot(e.ctx, ref("1"), stateVersion, upTo, func(snap store.Snapshot) bool {
				gotSnap, hadSnap = store.Snapshot{Version: snap.Version, Data: slices.Clone(snap.Data)}, true
				return accept
			}) {
				if err != nil {
					e.Fatalf("LoadFromSnapshot: %v", err)
				}
				versions = append(versions, rec.Version)
			}
			return gotSnap, hadSnap, versions
		}
		// No snapshot yet: every event from version 1.
		if _, had, vers := collect("v1", 0, true); had || !slices.Equal(vers, []uint64{1, 2, 3, 4, 5}) {
			e.Fatalf("without snapshot = had %v, vers %v; want false, [1 2 3 4 5]", had, vers)
		}
		if err := e.s.SaveSnapshot(e.ctx, ref("1"), "v1", store.Snapshot{Version: 3, Data: []byte("three")}); err != nil {
			e.Fatalf("SaveSnapshot: %v", err)
		}
		// Snapshot at 3: snapshot plus events 4, 5.
		if snap, had, vers := collect("v1", 0, true); !had || snap.Version != 3 || string(snap.Data) != "three" || !slices.Equal(vers, []uint64{4, 5}) {
			e.Errorf("with snapshot = %+v, had %v, vers %v; want v3 'three' + [4 5]", snap, had, vers)
		}
		// upTo equal to snapshot: snapshot and no events.
		if snap, had, vers := collect("v1", 3, true); !had || snap.Version != 3 || len(vers) != 0 {
			e.Errorf("upTo 3 = %+v, had %v, vers %v; want v3 + []", snap, had, vers)
		}
		// upTo before snapshot: no snapshot, events 1..2.
		if _, had, vers := collect("v1", 2, true); had || !slices.Equal(vers, []uint64{1, 2}) {
			e.Errorf("upTo 2 = had %v, vers %v; want false, [1 2]", had, vers)
		}
		// Different stateVersion: no snapshot, events 1..5.
		if _, had, vers := collect("v2", 0, true); had || !slices.Equal(vers, []uint64{1, 2, 3, 4, 5}) {
			e.Errorf("v2 = had %v, vers %v; want false, [1 2 3 4 5]", had, vers)
		}
		// Rejected (corrupt) snapshot: falls back to every event 1..5.
		if _, had, vers := collect("v1", 0, false); !had || !slices.Equal(vers, []uint64{1, 2, 3, 4, 5}) {
			e.Errorf("rejected snapshot = had %v, vers %v; want true, [1 2 3 4 5]", had, vers)
		}
		// Rejected snapshot with upTo=4: falls back to events 1..4.
		if _, had, vers := collect("v1", 4, false); !had || !slices.Equal(vers, []uint64{1, 2, 3, 4}) {
			e.Errorf("rejected snapshot upTo 4 = had %v, vers %v; want true, [1 2 3 4]", had, vers)
		}
	},

	// A deleted stream's events and snapshots are gone, and it takes no
	// more.
	"DeleteRemovesAStreamForGood": func(e *env) {
		gone := e.append("1", 0, 2)
		kept := e.append("2", 0, 1)
		if err := e.s.SaveSnapshot(e.ctx, ref("1"), "v1", store.Snapshot{Version: 2, Data: []byte("two")}); err != nil {
			e.Fatal(err)
		}
		if _, err := e.s.Append(e.ctx, keyed(events("3", 0, 1), "app/k"), store.Inline{}); err != nil {
			e.Fatal(err)
		}
		e.readable(4)
		// Not while a projection or reactor named has events of it to read.
		e.advance("ledger", 1, none)
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); !errors.Is(err, store.ErrBehind) {
			e.Fatalf("Delete while a projection is behind = %v, want ErrBehind", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 2 {
			e.Fatalf("after a refused Delete the stream has %d events, %v; want 2", len(got), err)
		}
		e.advance("ledger", 1, none)
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("the deleted stream has %d events, %v", len(got), err)
		}
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), "v1", 0); err != nil || ok {
			e.Errorf("the deleted stream has a snapshot: %v, %v", ok, err)
		}
		for _, r := range gone {
			if _, err := e.s.Event(e.ctx, r.Position); !errors.Is(err, store.ErrUnknownPosition) {
				e.Errorf("Event at a deleted stream's position = %v, want ErrUnknownPosition", err)
			}
		}
		for _, expected := range []uint64{0, 2} {
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), store.Inline{}); !errors.Is(err, store.ErrDeleted) {
				e.Errorf("Append to a deleted stream after version %d = %v, want ErrDeleted", expected, err)
			}
		}
		both := store.Append{Writes: []store.Write{
			{Stream: ref("2"), Expected: 1, Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}}},
			{Stream: ref("1"), Expected: 0},
		}}
		if _, err := e.s.Append(e.ctx, both, store.Inline{}); !errors.Is(err, store.ErrDeleted) {
			e.Errorf("Append of no event to a deleted stream = %v, want ErrDeleted", err)
		}
		// The other streams are as they were, and the log goes on past
		// what is gone.
		if got, err := store.Collect(e.s.Load(e.ctx, ref("2"), store.Range{})); err != nil || len(got) != 1 {
			e.Errorf("another stream has %d events, %v; want 1", len(got), err)
		}
		rest, _, err := e.s.ReadAfter(e.ctx, 0, 100)
		if err != nil || len(rest) != 2 || rest[0].Position != kept[0].Position {
			e.Errorf("ReadAfter = %v, %v; want the 2 events of the streams not deleted", positions(rest), err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/k", 0); err != nil || !ok {
			e.Errorf("another stream's command outcome = %v, %v; want it kept", ok, err)
		}
		// A stream with no events is deleted all the same.
		if err := e.s.Delete(e.ctx, ref("never"), nil); err != nil {
			e.Fatalf("Delete of a stream with no events: %v", err)
		}
		if _, err := e.s.Append(e.ctx, events("never", 0, 1), store.Inline{}); !errors.Is(err, store.ErrDeleted) {
			e.Errorf("Append to a stream deleted before its first event = %v, want ErrDeleted", err)
		}
		// Deleting again is nothing new.
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); err != nil {
			e.Errorf("Delete again: %v", err)
		}
	},

	// An append that has not committed when Delete begins is either
	// deleted with the stream or refused: no event is left once Delete
	// has succeeded.
	"DeleteWaitsForAnAppendInProgress": func(e *env) {
		e.append("1", 0, 1)
		inserted, release := make(chan struct{}), make(chan struct{})
		appended := make(chan error, 1)
		go func() {
			_, err := e.s.Append(e.ctx, events("1", 1, 2), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
				close(inserted)
				<-release
				return nil
			}})
			appended <- err
		}()
		<-inserted
		deleted := make(chan error, 1)
		go func() { deleted <- e.s.Delete(e.ctx, ref("1"), nil) }()
		select {
		case err := <-deleted:
			// An adapter whose Delete waits for no append in progress
			// may only have refused it.
			if err != nil {
				e.Fatalf("Delete during an append = %v", err)
			}
			close(release)
		case <-time.After(quiet):
			close(release)
			if err := <-deleted; err != nil {
				e.Fatalf("Delete: %v", err)
			}
		}
		if err := <-appended; err != nil && !errors.Is(err, store.ErrDeleted) {
			e.Errorf("the append in progress = %v, want it stored or ErrDeleted", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("after Delete the stream has %d events, %v; want none", len(got), err)
		}
		if _, err := e.s.Append(e.ctx, events("1", 3, 1), store.Inline{}); !errors.Is(err, store.ErrDeleted) {
			e.Errorf("Append after Delete = %v, want ErrDeleted", err)
		}
	},

	// Of appends racing a Delete, none leaves an event behind once Delete
	// has succeeded, and none succeeds after it.
	"DeleteRacingAppendsLeavesNoEvent": func(e *env) {
		const writers = 4
		stores := e.processes(2)
		var wg sync.WaitGroup
		errs := make(chan error, writers)
		for i := range writers {
			wg.Go(func() {
				s := stores[i%len(stores)]
				for {
					rs, err := store.Collect(s.Load(e.ctx, ref("1"), store.Range{Newest: true, Limit: 1}))
					if err != nil {
						errs <- err
						return
					}
					var version uint64
					if len(rs) > 0 {
						version = rs[0].Version
					}
					_, err = s.Append(e.ctx, events("1", version, 1), store.Inline{})
					switch {
					case errors.Is(err, store.ErrDeleted):
						return
					case err != nil && !errors.Is(err, store.ErrVersionConflict):
						errs <- err
						return
					}
				}
			})
		}
		e.eventually("the writers append", func() bool {
			rs, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{}))
			return err == nil && len(rs) >= 10
		})
		if err := e.s.Delete(e.ctx, ref("1"), nil); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			e.Errorf("a writer: %v", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("after Delete the stream has %d events, %v; want none", len(got), err)
		}
		rest, _, err := e.s.ReadAfter(e.ctx, 0, 1000)
		if err != nil || len(rest) != 0 {
			e.Errorf("ReadAfter after Delete = %d events, %v; want none", len(rest), err)
		}
	},
}
