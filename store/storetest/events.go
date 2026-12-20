package storetest

import (
	"context"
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
	"SourceSurvivesReopenAndMigration": func(e *env) {
		first, err := e.s.Source(e.ctx)
		if err != nil || first == "" {
			e.Fatalf("Source = %q, %v", first, err)
		}
		reopened := e.h.Open()
		if err := reopened.Migrate(e.ctx, nil); err != nil {
			e.Fatal(err)
		}
		second, err := reopened.Source(e.ctx)
		if err != nil || first != second {
			e.Fatalf("source changed: %q -> %q, %v", first, second, err)
		}
	},
	// Shards returns a positive shard count, Ping succeeds, and store.Shard is
	// deterministic and within range.
	"ShardsAndPing": func(e *env) {
		if err := e.s.Ping(e.ctx); err != nil {
			e.Fatalf("Ping: %v", err)
		}
		shards := e.s.Shards()
		if shards < 1 {
			e.Fatalf("Shards() = %d, want >= 1", shards)
		}
		for i := range 50 {
			r := ref(fmt.Sprintf("stream-%d", i))
			sh := store.Shard(r, shards)
			if sh < 0 || int(sh) >= shards {
				e.Fatalf("Shard(%v, %d) = %d, out of range", r, shards, sh)
			}
			if again := store.Shard(r, shards); again != sh {
				e.Fatalf("Shard(%v) not deterministic: %d vs %d", r, sh, again)
			}
		}
	},

	// Migrate runs again, and from several processes at once, and runs what it
	// is given in its transaction.
	"MigrateRunsRepeatedlyAndConcurrently": func(e *env) {
		var wg sync.WaitGroup
		errs := make([]error, 3)
		for i := range errs {
			s := e.h.Open()
			wg.Go(func() {
				errs[i] = s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
					return see(ctx, tx, "migrated", store.EventKey{Shard: 0, Seq: uint64(i + 1)})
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

	// What Migrate is given fails: nothing it wrote is kept.
	"MigrateRollsBackWhatFails": func(e *env) {
		unlucky := errors.New("unlucky")
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
			if err := see(ctx, tx, "migrated", store.EventKey{Shard: 0, Seq: 1}); err != nil {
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

	// IsUniqueViolation tells a duplicate unique value from other errors, and
	// IsTransient rejects non-transient errors.
	"IsUniqueViolation": func(e *env) {
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		err := e.s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
			return tx.Exec(ctx, `INSERT INTO storetest_once (id) VALUES (1)`)
		})
		if err == nil || !e.s.IsUniqueViolation(err) {
			e.Errorf("IsUniqueViolation(%v) = false for a duplicate key", err)
		}
		if e.s.IsTransient(err) {
			e.Errorf("IsTransient(%v) = true for a duplicate key, which retrying does not cure", err)
		}
		err = e.s.Migrate(e.ctx, func(ctx context.Context, tx store.Tx) error {
			return tx.Exec(ctx, `SELECT * FROM storetest_no_such_table`)
		})
		if err == nil || e.s.IsUniqueViolation(err) {
			e.Errorf("IsUniqueViolation(%v) = true for a missing table", err)
		}
		for _, err := range []error{nil, errors.New("the handler's own"), context.Canceled} {
			if e.s.IsUniqueViolation(err) || e.s.IsTransient(err) {
				e.Errorf("IsUniqueViolation or IsTransient is true for %v", err)
			}
		}
	},

	// Trace sends the spans of the rounds that read events to the provider,
	// and a round that finds nothing to do leaves none.
	"TraceGetsTheRoundsThatReadEvents": func(e *env) {
		spans := &recorder{}
		s := e.h.Open()
		s.Trace(spans)
		react := func(_ context.Context, rs []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
			return len(rs), nil, nil
		}
		for sh := range int16(s.Shards()) {
			if _, _, _, err := s.ReactShard(e.ctx, "ledger", sh, 10, acknowledge); err != nil {
				e.Fatalf("ReactShard: %v", err)
			}
			if _, _, _, err := s.ReactShard(e.ctx, "mailer", sh, 10, react); err != nil {
				e.Fatalf("ReactShard: %v", err)
			}
		}
		if got := spans.names(); len(got) != 0 {
			e.Errorf("rounds with nothing to read left the spans %q", got)
		}
		recs := e.append("traced", 0, 1)
		sh := recs[0].Shard
		if _, n, _, err := s.ReactShard(e.ctx, "ledger", sh, 10, acknowledge); err != nil || n != 1 {
			e.Fatalf("ReactShard = %d, %v", n, err)
		}
		advanced := len(spans.names())
		if advanced == 0 {
			e.Error("a reactor's round that read an event left no span")
		}
		if _, done, _, err := s.ReactShard(e.ctx, "mailer", sh, 10, react); err != nil || done != 1 {
			e.Fatalf("ReactShard = done %d, %v", done, err)
		}
		if len(spans.names()) == advanced {
			e.Error("a reactor's round that read an event left no span")
		}
	},
}

// recorder is a tracer provider that keeps the names of the spans started
// with its tracers.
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

// keyed attaches a deduplication Outcome to a, recording each write's resulting
// version as urdr's command engine does.
func keyed(a store.Append, key string) store.Append {
	o := &store.Outcome{Key: key, Command: "x.v1.Do"}
	for _, w := range a.Writes {
		o.Streams = append(o.Streams, store.StreamVersion{
			Stream:  w.Stream,
			Version: w.Expected + uint64(len(w.Events)),
		})
	}
	a.Outcome = o
	return a
}

var eventsTests = map[string]func(*env){
	// Append gives the events the versions after the expected one and
	// contiguous per-shard sequences, and stores what they came with.
	"AppendReturnsTheRecordsAReadReturns": func(e *env) {
		// What a process has of the events it appended is what a read of
		// them gives, the time the store gave them too: a reaction to an
		// event is the same whichever it is given.
		same := func(what string, got []store.Record) {
			e.Helper()
			for _, r := range got {
				read, err := e.s.Event(e.ctx, r.Key())
				if err != nil {
					e.Fatalf("%s: Event(%v): %v", what, r.Key(), err)
				}
				if r.StoredAt.IsZero() || !r.StoredAt.Equal(read.StoredAt) || !r.RecordedAt.Equal(read.RecordedAt) {
					e.Errorf("%s: the record of %v is stored at %v and recorded at %v, a read has %v and %v", what, r.Key(), r.StoredAt, r.RecordedAt, read.StoredAt, read.RecordedAt)
				}
				if r.Stream != read.Stream || r.Version != read.Version || r.Case != read.Case || string(r.Data) != string(read.Data) ||
					r.TraceContext != read.TraceContext || r.Metadata != read.Metadata {
					e.Errorf("%s: the record of %v is %+v, a read has %+v", what, r.Key(), r, read)
				}
			}
		}
		meta := store.Metadata{Command: "x.v1.Open", RunID: "run", Origin: store.Origin{
			CausedBy: store.ScopePosition("source", "3:7"), CorrelationID: "corr", Actor: "alice"}}
		trace := "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
		one, err := e.s.Append(e.ctx, store.Append{TraceContext: trace, Metadata: meta,
			Writes: []store.Write{{Stream: ref("same-1"), Events: []store.NewEvent{{Case: "opened", Data: []byte("a")}}}}}, nil)
		if err != nil || len(one) != 1 {
			e.Fatalf("Append = %v, %v", one, err)
		}
		same("one event", one)
		three, err := e.s.Append(e.ctx, store.Append{TraceContext: trace, Metadata: meta,
			Writes: []store.Write{{Stream: ref("same-4"), Events: []store.NewEvent{
				{Case: "opened", Data: []byte("f")}, {Case: "deposited", Data: []byte("g")}, {Case: "withdrawn", Data: []byte("h")}}}}}, nil)
		if err != nil || len(three) != 3 {
			e.Fatalf("Append of three events = %v, %v", three, err)
		}
		same("three events of one stream", three)
		several, err := e.s.Append(e.ctx, store.Append{TraceContext: trace, Metadata: meta,
			Writes: []store.Write{
				{Stream: ref("same-1"), Expected: 1, Events: []store.NewEvent{{Case: "deposited", Data: []byte("b")}, {Case: "withdrawn", Data: []byte("c")}}},
				{Stream: ref("same-2"), Events: []store.NewEvent{{Case: "opened", Data: []byte("d")}}},
			}}, nil)
		if err != nil || len(several) != 3 {
			e.Fatalf("Append to two streams = %v, %v", several, err)
		}
		same("two streams", several)
		inline, err := e.s.Append(e.ctx, store.Append{TraceContext: trace, Metadata: meta,
			Writes: []store.Write{{Stream: ref("same-3"), Events: []store.NewEvent{{Case: "opened", Data: []byte("e")}}}}},
			func(_ context.Context, _ store.Tx, rs []store.Record) error {
				if rs[0].Seq == 0 {
					return store.ErrUnconfirmed
				}
				return nil
			})
		if err != nil || len(inline) != 1 {
			e.Fatalf("Append with an inline callback = %v, %v", inline, err)
		}
		same("with an inline callback", inline)
	},

	"AppendStoresTheEvents": func(e *env) {
		before := time.Now().Add(-time.Minute)
		causedBy := store.ScopePosition("source", "0:7")
		a := store.Append{
			Writes: []store.Write{{Stream: ref("1"), Events: []store.NewEvent{
				{Case: "opened", Data: []byte("first")},
				{Case: "deposited", Data: []byte{}},
			}}},
			TraceContext: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
			Metadata: store.Metadata{Command: "x.v1.Open", RunID: "run", Origin: store.Origin{
				CausedBy: causedBy, CorrelationID: "corr", Actor: "alice"}},
		}
		var inlined, early []store.Record
		records, err := e.s.Append(e.ctx, a, func(_ context.Context, _ store.Tx, rs []store.Record) error {
			if rs[0].Seq == 0 {
				early = slices.Clone(rs)
				return store.ErrUnconfirmed
			}
			inlined = slices.Clone(rs)
			return nil
		})
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if len(records) != 2 || len(inlined) != 2 {
			e.Fatalf("Append returned %d records and passed %d to inline, want 2 and 2", len(records), len(inlined))
		}
		wantShard := store.Shard(ref("1"), e.s.Shards())
		check := func(what string, got []store.Record, dataOnly bool) {
			e.Helper()
			if len(got) != 2 {
				e.Fatalf("%s: %d events, want 2", what, len(got))
			}
			for i, r := range got {
				want := a.Writes[0].Events[i]
				if r.Stream != ref("1") || r.Version != uint64(i+1) || r.Shard != wantShard || string(r.Data) != string(want.Data) {
					e.Errorf("%s: event %d is %+v, want version %d shard %d of account-1 with data %q", what, i, r, i+1, wantShard, want.Data)
				}
				if dataOnly {
					continue
				}
				if r.Case != want.Case || r.TraceContext != a.TraceContext || r.Metadata != a.Metadata {
					e.Errorf("%s: event %d is %+v, want the case, trace context and metadata it was appended with", what, i, r)
				}
				if r.Key() != records[i].Key() || r.Key().IsZero() {
					e.Errorf("%s: event %d is at %v, want %v", what, i, r.Key(), records[i].Key())
				}
				if r.RecordedAt.Before(before) || r.RecordedAt.After(time.Now().Add(time.Minute)) || !r.RecordedAt.Equal(records[i].RecordedAt) {
					e.Errorf("%s: event %d was recorded at %v, want now, at %v", what, i, r.RecordedAt, records[i].RecordedAt)
				}
			}
		}
		check("Append", records, false)
		check("inline", inlined, false)
		// A store may call inline before the append is confirmed, with the
		// records as they will be but for their sequences.
		for i, r := range early {
			if want := inlined[i]; r.Seq != 0 || r.Stream != want.Stream || r.Version != want.Version || r.Shard != want.Shard ||
				!r.RecordedAt.Equal(want.RecordedAt) || r.Case != want.Case || string(r.Data) != string(want.Data) || r.Metadata != want.Metadata {
				e.Errorf("inline called early: event %d is %+v, want %+v without its sequence", i, r, want)
			}
		}
		if records[0].Seq != 1 || records[1].Seq != 2 {
			e.Errorf("seqs = %d, %d; want contiguous 1, 2", records[0].Seq, records[1].Seq)
		}
		loaded, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{}))
		if err != nil {
			e.Fatalf("Load: %v", err)
		}
		check("Load", loaded, false)
		dataOnly, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{DataOnly: true}))
		if err != nil {
			e.Fatalf("Load(DataOnly): %v", err)
		}
		check("Load of the data only", dataOnly, true)
		for i := range records {
			r, err := e.s.Event(e.ctx, records[i].Key())
			if err != nil {
				e.Fatalf("Event(%v): %v", records[i].Key(), err)
			}
			merged := slices.Clone(records)
			merged[i] = r
			check("Event", merged, false)
		}
		check("ReadAfter", e.readable(2), false)
		if _, err := e.s.Event(e.ctx, store.EventKey{}); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("Event(zero) = %v, want ErrUnknownPosition", err)
		}
		if _, err := e.s.Event(e.ctx, store.EventKey{Shard: wantShard, Seq: records[1].Seq + 1000}); !errors.Is(err, store.ErrUnknownPosition) {
			e.Errorf("Event at an unknown key = %v, want ErrUnknownPosition", err)
		}
		// Another stream type with the same id is a different stream.
		if got, err := store.Collect(e.s.Load(e.ctx, store.StreamRef{Type: "savings", ID: "1"}, store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("Load of another stream type = %v, %v; want nothing", got, err)
		}
		// Fast path (inline == nil): both single-event and multi-event.
		fast1, err := e.s.Append(e.ctx, events("1", 2, 1), nil)
		if err != nil || len(fast1) != 1 || fast1[0].Version != 3 || fast1[0].Seq != 3 {
			e.Fatalf("fast 1-event Append = %+v, %v", fast1, err)
		}
		fast2, err := e.s.Append(e.ctx, events("1", 3, 2), nil)
		if err != nil || len(fast2) != 2 || fast2[0].Version != 4 || fast2[1].Version != 5 || fast2[0].Seq != 4 || fast2[1].Seq != 5 {
			e.Fatalf("fast multi-event Append = %+v, %v", fast2, err)
		}
	},

	// An event is appended only at the version after the one the command
	// decided on, on both the fast path (inline == nil) and the full path.
	"AppendRefusesAStreamThatMovedOn": func(e *env) {
		e.append("1", 0, 2)
		for _, expected := range []uint64{0, 1} {
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), nil); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("fast Append after version %d of a stream at 2 = %v, want ErrVersionConflict", expected, err)
			}
			if _, err := e.s.Append(e.ctx, events("1", expected, 2), nil); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("fast multi-event Append after version %d = %v, want ErrVersionConflict", expected, err)
			}
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), none); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("full Append after version %d of a stream at 2 = %v, want ErrVersionConflict", expected, err)
			}
		}
		e.append("1", 2, 1)
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 3 {
			e.Errorf("the stream has %d events, %v; want 3", len(got), err)
		}
	},

	// Of the processes that append to a stream at one version at once, one wins.
	"OneOfConcurrentAppendsWins": func(e *env) {
		const writers, rounds = 8, 5
		stores := []store.Store{e.s, e.h.Open()}
		for round := range uint64(rounds) {
			var wg sync.WaitGroup
			errs := make([]error, writers)
			for i := range writers {
				wg.Go(func() {
					_, errs[i] = stores[i%len(stores)].Append(e.ctx, events("1", round, 1), seeRecords(fmt.Sprintf("writer-%d", i)))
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
		if n := e.count(`SELECT count(*) FROM storetest_seen`); n != rounds {
			e.Errorf("the inline handlers left %d rows, want the %d winners'", n, rounds)
		}
	},

	// What inline writes is stored with the events or not at all.
	"InlineIsInTheAppendsTransaction": func(e *env) {
		unlucky := errors.New("unlucky")
		_, err := e.s.Append(e.ctx, events("1", 0, 2), func(ctx context.Context, tx store.Tx, rs []store.Record) error {
			if err := see(ctx, tx, "inline", eventKeys(rs)...); err != nil {
				return err
			}
			return unlucky
		})
		if !errors.Is(err, unlucky) {
			e.Fatalf("Append = %v, want inline's error as it is", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("after inline failed the stream has %d events, %v; want none", len(got), err)
		}
		if got := e.seen("inline"); len(got) != 0 {
			e.Errorf("after inline failed its rows are kept: %v", got)
		}
		records, err := e.s.Append(e.ctx, events("1", 0, 2), seeRecords("inline"))
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		if got := e.seen("inline"); !slices.Equal(got, eventKeys(records)) {
			e.Errorf("inline wrote %v, want the events' keys %v", got, eventKeys(records))
		}
		// A duplicate unique value in inline is told as one and rolls back events.
		e.exec(`INSERT INTO storetest_once (id) VALUES (1)`)
		_, err = e.s.Append(e.ctx, events("1", 2, 1), func(ctx context.Context, tx store.Tx, _ []store.Record) error {
			return tx.Exec(ctx, `INSERT INTO storetest_once (id) VALUES (1)`)
		})
		if err == nil || !e.s.IsUniqueViolation(err) {
			e.Errorf("Append whose inline breaks a unique key = %v, want an error IsUniqueViolation tells", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 2 {
			e.Errorf("the stream has %d events, %v; want 2", len(got), err)
		}
	},

	// What inline executes without asking for the records' sequences is
	// stored with the events too, and not at all for an append that is
	// refused, whenever the store called inline.
	"InlineOfARefusedAppendWritesNothing": func(e *env) {
		// An inline that only writes, one that reads before it writes, and
		// one that reads and then asks for the sequences.
		writes := func(id int) func(context.Context, store.Tx, []store.Record) error {
			return func(ctx context.Context, tx store.Tx, _ []store.Record) error {
				return tx.Exec(ctx, `INSERT INTO storetest_once (id) VALUES ($1)`, id)
			}
		}
		reads := func(id int) func(context.Context, store.Tx, []store.Record) error {
			return func(ctx context.Context, tx store.Tx, rs []store.Record) error {
				var n int
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM storetest_once WHERE id = $1`, id).Scan(&n); err != nil {
					return err
				}
				return writes(id+n)(ctx, tx, rs)
			}
		}
		asks := func(id int) func(context.Context, store.Tx, []store.Record) error {
			return func(ctx context.Context, tx store.Tx, rs []store.Record) error {
				if err := reads(id)(ctx, tx, rs); err != nil {
					return err
				}
				if len(rs) > 0 && rs[0].Seq == 0 {
					return store.ErrUnconfirmed
				}
				return nil
			}
		}
		id, stored, version := 0, 0, uint64(0)
		for name, inline := range map[string]func(int) func(context.Context, store.Tx, []store.Record) error{
			"writes": writes, "reads": reads, "reads and asks for the sequences": asks,
		} {
			key := "k " + name
			first := keyed(events("1", version, 1), key)
			id++
			if _, err := e.s.Append(e.ctx, first, inline(id)); err != nil {
				e.Fatalf("an inline that %s: Append: %v", name, err)
			}
			stored += id
			id++
			if _, err := e.s.Append(e.ctx, events("1", version, 1), inline(id)); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("an inline that %s: a stale append = %v, want ErrVersionConflict", name, err)
			}
			version++
			again := keyed(events("1", version, 1), key)
			id++
			if _, err := e.s.Append(e.ctx, again, inline(id)); !errors.Is(err, store.ErrDuplicateCommand) {
				e.Errorf("an inline that %s: an append with a taken command id = %v, want ErrDuplicateCommand", name, err)
			}
			if n, sum := e.count(`SELECT count(*) FROM storetest_once`), e.count(`SELECT coalesce(sum(id), 0) FROM storetest_once`); n != int(version) || sum != stored {
				e.Errorf("an inline that %s left %d rows whose ids add up to %d, want only those of the %d appends that were stored (%d)", name, n, sum, version, stored)
			}
			if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != int(version) {
				e.Errorf("an inline that %s: the stream has %d events, %v; want %d", name, len(got), err, version)
			}
		}
		// An append without an event has no record its inline could tell an
		// unconfirmed call by: it is called once, and only for the append
		// that stands.
		called := 0
		counts := func(context.Context, store.Tx, []store.Record) error { called++; return nil }
		for i, want := range []error{nil, store.ErrDuplicateCommand} {
			none := keyed(events("1", version, 0), "k none")
			if _, err := e.s.Append(e.ctx, none, counts); !errors.Is(err, want) {
				e.Errorf("append %d without an event = %v, want %v", i, err, want)
			}
		}
		if _, err := e.s.Append(e.ctx, events("1", version-1, 0), counts); !errors.Is(err, store.ErrVersionConflict) {
			e.Errorf("a stale append without an event = %v, want ErrVersionConflict", err)
		}
		if called != 1 {
			e.Errorf("the inline of the appends without an event was called %d times, want once", called)
		}
	},

	// A command on two streams (including across different shards) appends to
	// both or to neither, returns records in write order, and concurrent
	// opposite-order cross-shard appends do not deadlock.
	"AppendToSeveralStreamsIsAtomic": func(e *env) {
		a, b := e.findDifferentShardStreams()
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{
			{Stream: b, Expected: 0, Events: []store.NewEvent{{Case: "deposited", Data: []byte{0}}}},
		}}, nil); err != nil {
			e.Fatal(err)
		}
		two := func(va, vb uint64) store.Append {
			return store.Append{Writes: []store.Write{
				{Stream: a, Expected: va, Events: []store.NewEvent{{Case: "withdrawn", Data: []byte{1}}}},
				{Stream: b, Expected: vb, Events: []store.NewEvent{{Case: "deposited", Data: []byte{2}}, {Case: "deposited", Data: []byte{3}}}},
			}}
		}
		if _, err := e.s.Append(e.ctx, two(0, 0), nil); !errors.Is(err, store.ErrVersionConflict) {
			e.Fatalf("Append with one stream moved on = %v, want ErrVersionConflict", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, a, store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("the other stream has %d events, %v; want none", len(got), err)
		}
		records, err := e.s.Append(e.ctx, two(0, 1), nil)
		if err != nil || len(records) != 3 {
			e.Fatalf("Append = %v, %v; want 3 records", records, err)
		}
		if records[0].Stream != a || records[0].Version != 1 || records[1].Stream != b || records[1].Version != 2 || records[2].Version != 3 {
			e.Errorf("records = %+v, want a's event then b's two, in write order", records)
		}
		// A write with no event appends nothing and still checks expected version.
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: a, Expected: 0}}}, nil); !errors.Is(err, store.ErrVersionConflict) {
			e.Errorf("Append of no event with stale expected = %v, want ErrVersionConflict", err)
		}
		var passed []store.Record
		if rs, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: a, Expected: 1}}}, func(_ context.Context, _ store.Tx, rs []store.Record) error {
			passed = rs
			return nil
		}); err != nil || len(rs) != 0 || len(passed) != 0 {
			e.Errorf("Append of no event = %v, %v (inline got %v); want nothing", rs, err, passed)
		}

		// Concurrent opposite-order two-stream appends spanning two shards do
		// not deadlock.
		const rounds = 6
		other := e.h.Open()
		va, vb := uint64(1), uint64(3)
		for range rounds {
			var wg sync.WaitGroup
			errs := make([]error, 2)
			wg.Go(func() {
				_, errs[0] = e.s.Append(e.ctx, store.Append{Writes: []store.Write{
					{Stream: a, Expected: va, Events: []store.NewEvent{{Case: "x", Data: []byte{1}}}},
					{Stream: b, Expected: vb, Events: []store.NewEvent{{Case: "y", Data: []byte{2}}}},
				}}, nil)
			})
			wg.Go(func() {
				_, errs[1] = other.Append(e.ctx, store.Append{Writes: []store.Write{
					{Stream: b, Expected: vb, Events: []store.NewEvent{{Case: "y", Data: []byte{2}}}},
					{Stream: a, Expected: va, Events: []store.NewEvent{{Case: "x", Data: []byte{1}}}},
				}}, nil)
			})
			wg.Wait()
			won := 0
			for _, err := range errs {
				if err == nil {
					won++
				} else if !errors.Is(err, store.ErrVersionConflict) {
					e.Fatalf("concurrent cross-shard append error: %v", err)
				}
			}
			if won != 1 {
				e.Fatalf("expected exactly 1 winner in cross-shard race, got %d (%v)", won, errs)
			}
			va++
			vb++
		}
	},

	// A command's key is recorded once, with its token and stream versions.
	"ACommandsOutcomeIsRecordedOnce": func(e *env) {
		records, err := e.s.Append(e.ctx, keyed(events("1", 0, 2), "app/k"), nil)
		if err != nil {
			e.Fatalf("Append: %v", err)
		}
		wantToken := store.FormatToken(eventKeys(records)...)
		o, ok, err := e.s.Outcome(e.ctx, "app/k", 0)
		if err != nil || !ok {
			e.Fatalf("Outcome = %v, %v", ok, err)
		}
		if o.Key != "app/k" || o.Command != "x.v1.Do" || o.Token != wantToken || len(o.Rejection) != 0 ||
			len(o.Streams) != 1 || o.Streams[0] != (store.StreamVersion{Stream: ref("1"), Version: 2}) {
			e.Errorf("outcome = %+v, want stream at version 2 and token %q", o, wantToken)
		}
		// Sent again, on the stream as it is now or on another.
		for _, again := range []store.Append{events("1", 2, 1), events("2", 0, 1)} {
			if _, err := e.s.Append(e.ctx, keyed(again, "app/k"), seeRecords("again")); !errors.Is(err, store.ErrDuplicateCommand) {
				e.Errorf("Append with a recorded key = %v, want ErrDuplicateCommand", err)
			}
		}
		if err := e.s.Reject(e.ctx, store.Outcome{Key: "app/k", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: []byte{8, 9}}, nil, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject with a recorded key = %v, want ErrDuplicateCommand", err)
		}
		if n := len(e.readable(2)); n != 2 || len(e.seen("again")) != 0 {
			e.Errorf("the repeats left %d events and %d inline rows, want 2 and none", n, len(e.seen("again")))
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/other", 0); err != nil || ok {
			e.Errorf("Outcome of a key not recorded = %v, %v", ok, err)
		}
		// An append that fails records no outcome.
		if _, err := e.s.Append(e.ctx, keyed(events("1", 0, 1), "app/stale"), nil); !errors.Is(err, store.ErrVersionConflict) {
			e.Fatalf("Append = %v, want ErrVersionConflict", err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/stale", 0); err != nil || ok {
			e.Errorf("Outcome of an append that failed = %v, %v; want none", ok, err)
		}

		// A command on two streams that appends to one of them only.
		e.append("second", 0, 1)
		pair := events("the-first", 0, 2)
		pair.Writes = append(pair.Writes, store.Write{Stream: ref("second"), Expected: 1})
		records, err = e.s.Append(e.ctx, keyed(pair, "app/pair"), nil)
		if err != nil || len(records) != 2 {
			e.Fatalf("Append of a command on two streams = %v, %v; want 2 events", records, err)
		}
		want := []store.StreamVersion{{Stream: ref("the-first"), Version: 2}, {Stream: ref("second"), Version: 1}}
		wantToken = store.FormatToken(eventKeys(records)...)
		o, ok, err = e.s.Outcome(e.ctx, "app/pair", 0)
		if err != nil || !ok || !slices.Equal(o.Streams, want) || o.Token != wantToken || len(o.Rejection) != 0 {
			e.Errorf("outcome = %+v, %v, %v; want streams %+v and token %q", o, ok, err, want, wantToken)
		}
		// And one that appends to both streams.
		both := events("the-first", 2, 1)
		both.Writes = append(both.Writes, events("second", 1, 2).Writes...)
		records, err = e.s.Append(e.ctx, keyed(both, "app/both"), nil)
		if err != nil || len(records) != 3 {
			e.Fatalf("Append to two streams = %v, %v; want 3 events", records, err)
		}
		want = []store.StreamVersion{{Stream: ref("the-first"), Version: 3}, {Stream: ref("second"), Version: 3}}
		wantToken = store.FormatToken(eventKeys(records)...)
		o, ok, err = e.s.Outcome(e.ctx, "app/both", 0)
		if err != nil || !ok || !slices.Equal(o.Streams, want) || o.Token != wantToken {
			e.Errorf("outcome = %+v, %v, %v; want streams %+v and token %q", o, ok, err, want, wantToken)
		}
		if _, err := e.s.Append(e.ctx, keyed(pair, "app/pair"), nil); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Append of the command on two streams again = %v, want ErrDuplicateCommand", err)
		}
	},

	// The snapshots of an append are stored with its events or not at all.
	"AppendStoresItsSnapshots": func(e *env) {
		with := func(a store.Append, version uint64, data string) store.Append {
			a.Snapshots = []store.SnapshotWrite{{Stream: ref("1"), StateVersion: "v1", Snapshot: store.Snapshot{Version: version, Data: []byte(data)}}}
			return a
		}
		stored := func(want string, version uint64) {
			e.Helper()
			snap, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), "v1", 0)
			if err != nil || ok != (want != "") || string(snap.Data) != want || snap.Version != version {
				e.Errorf("the snapshot is %q at version %d, %v, %v; want %q at %d", snap.Data, snap.Version, ok, err, want, version)
			}
		}
		if _, err := e.s.Append(e.ctx, with(events("1", 1, 1), 2, "stale"), nil); !errors.Is(err, store.ErrVersionConflict) {
			e.Errorf("a stale append = %v, want ErrVersionConflict", err)
		}
		stored("", 0)
		if _, err := e.s.Append(e.ctx, with(events("1", 0, 2), 2, "two"), nil); err != nil {
			e.Fatalf("Append: %v", err)
		}
		stored("two", 2)
		if _, err := e.s.Append(e.ctx, with(keyed(events("1", 2, 1), "app/snap"), 3, "three"), seeRecords("snap")); err != nil {
			e.Fatalf("Append with a command id and inline: %v", err)
		}
		stored("three", 3)
		if _, err := e.s.Append(e.ctx, with(keyed(events("1", 3, 1), "app/snap"), 4, "again"), nil); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("an append with a taken command id = %v, want ErrDuplicateCommand", err)
		}
		stored("three", 3)
	},

	// A rejection decided on a state is recorded only while the streams are
	// at the versions of that state.
	"ARejectionIsRecordedForTheStateItWasDecidedOn": func(e *env) {
		if _, err := e.s.Append(e.ctx, events("1", 0, 2), nil); err != nil {
			e.Fatalf("Append: %v", err)
		}
		rejection := []byte{8, 9}
		at := func(versions ...uint64) []store.StreamVersion {
			out := []store.StreamVersion{{Stream: ref("1"), Version: versions[0]}}
			if len(versions) > 1 {
				out = append(out, store.StreamVersion{Stream: ref("2"), Version: versions[1]})
			}
			return out
		}
		outcome := func(key string, streams int) store.Outcome {
			return store.Outcome{Key: key, Command: "x.v1.Do", Rejection: rejection,
				Streams: []store.StreamVersion{{Stream: ref("1")}, {Stream: ref("2")}}[:streams]}
		}
		for _, c := range []struct {
			key   string
			stale []uint64
			fresh []uint64
		}{
			{"app/one", []uint64{1}, []uint64{2}},
			{"app/first", []uint64{1, 0}, []uint64{2, 0}},
			{"app/second", []uint64{2, 1}, []uint64{2, 0}},
		} {
			o := outcome(c.key, len(c.fresh))
			if err := e.s.Reject(e.ctx, o, at(c.stale...), 0); !errors.Is(err, store.ErrVersionConflict) {
				e.Errorf("%s: Reject at %v = %v, want ErrVersionConflict", c.key, c.stale, err)
			}
			if got, ok, err := e.s.Outcome(e.ctx, c.key, 0); err != nil || ok {
				e.Errorf("%s: after the refused Reject the outcome is %+v, %v, %v; want none", c.key, got, ok, err)
			}
			if err := e.s.Reject(e.ctx, o, at(c.fresh...), 0); err != nil {
				e.Errorf("%s: Reject at %v = %v", c.key, c.fresh, err)
			}
			if got, ok, err := e.s.Outcome(e.ctx, c.key, 0); err != nil || !ok || string(got.Rejection) != string(rejection) {
				e.Errorf("%s: the outcome is %+v, %v, %v; want the rejection", c.key, got, ok, err)
			}
			// A key that is taken is told before a stale state, and with
			// its outcome when the store has it at hand.
			err := e.s.Reject(e.ctx, o, at(c.stale...), 0)
			if !errors.Is(err, store.ErrDuplicateCommand) {
				e.Errorf("%s: Reject again = %v, want ErrDuplicateCommand", c.key, err)
			}
			if taken := new(*store.DuplicateCommandError); errors.As(err, taken) &&
				((*taken).Outcome.Key != c.key || string((*taken).Outcome.Rejection) != string(rejection)) {
				e.Errorf("%s: Reject again came with the outcome %+v, want the recorded one", c.key, (*taken).Outcome)
			}
		}
	},

	// A rejection is recorded with its status, once.
	"ARejectionIsRecordedOnce": func(e *env) {
		rejection := []byte{8, 9, 18, 2, 110, 111}
		o := store.Outcome{Key: "app/r", Command: "x.v1.Withdraw", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: rejection}
		if err := e.s.Reject(e.ctx, o, nil, 0); err != nil {
			e.Fatalf("Reject: %v", err)
		}
		if err := e.s.Reject(e.ctx, o, nil, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject again = %v, want ErrDuplicateCommand", err)
		}
		got, ok, err := e.s.Outcome(e.ctx, "app/r", 0)
		if err != nil || !ok || string(got.Rejection) != string(rejection) || got.Command != o.Command || got.Token != "" ||
			len(got.Streams) != 1 || got.Streams[0] != o.Streams[0] {
			e.Errorf("outcome = %+v, %v, %v; want the rejection", got, ok, err)
		}
		if _, err := e.s.Append(e.ctx, keyed(events("1", 0, 1), "app/r"), nil); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Append with a rejected key = %v, want ErrDuplicateCommand", err)
		}
		// A rejected command on two streams preserves both in order.
		two := store.Outcome{Key: "app/r2", Command: "x.v1.Transfer", Rejection: rejection,
			Streams: []store.StreamVersion{{Stream: ref("the-first")}, {Stream: ref("second")}}}
		if err := e.s.Reject(e.ctx, two, nil, 0); err != nil {
			e.Fatalf("Reject of a command on two streams: %v", err)
		}
		got, ok, err = e.s.Outcome(e.ctx, "app/r2", 0)
		if err != nil || !ok || string(got.Rejection) != string(rejection) || got.Token != "" || !slices.Equal(got.Streams, two.Streams) {
			e.Errorf("outcome = %+v, %v, %v; want the rejection with its two streams %+v", got, ok, err, two.Streams)
		}
		if err := e.s.Reject(e.ctx, two, nil, 0); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Reject of a command on two streams again = %v, want ErrDuplicateCommand", err)
		}
	},

	// Of the processes that run a command with one key at once, one records it.
	"OneOfConcurrentCommandsWithAKeyWins": func(e *env) {
		const writers = 8
		stores := []store.Store{e.s, e.h.Open()}
		var wg sync.WaitGroup
		errs := make([]error, writers)
		for i := range writers {
			wg.Go(func() {
				if i == 0 {
					errs[i] = stores[0].Reject(e.ctx, store.Outcome{Key: "app/k", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("0")}}, Rejection: []byte{8, 9}}, nil, 0)
					return
				}
				_, errs[i] = stores[i%len(stores)].Append(e.ctx, keyed(events(fmt.Sprint(i), 0, 1), "app/k"), nil)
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

	// The store's own retention, which urdr passes back to it, keeps a
	// fresh outcome.
	"OutcomesLastForTheStoresRetention": func(e *env) {
		retention := e.s.OutcomeRetention()
		if retention < 0 {
			e.Fatalf("OutcomeRetention = %v, want 0 or more", retention)
		}
		a := keyed(events("1", 0, 1), "app/own")
		a.Retention = retention
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
			e.Fatal(err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/own", retention); err != nil || !ok {
			e.Errorf("Outcome within the store's retention = %v, %v", ok, err)
		}
		again := keyed(events("1", 1, 1), "app/own")
		again.Retention = retention
		if _, err := e.s.Append(e.ctx, again, nil); !errors.Is(err, store.ErrDuplicateCommand) {
			e.Errorf("Append with a key within the store's retention = %v, want ErrDuplicateCommand", err)
		}
	},

	// An outcome older than the retention expires, and Purge deletes it.
	"OutcomesLastForTheRetention": func(e *env) {
		a := keyed(events("1", 0, 1), "app/old")
		a.Retention = time.Hour
		if _, err := e.s.Append(e.ctx, a, nil); err != nil {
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
		if _, err := e.s.Append(e.ctx, again, nil); err != nil {
			e.Errorf("Append with a key older than the retention = %v", err)
		}
		if err := e.s.Reject(e.ctx, store.Outcome{Key: "app/new", Command: "x.v1.Do", Streams: []store.StreamVersion{{Stream: ref("1")}}, Rejection: []byte{8, 9}}, nil, 0); err != nil {
			e.Fatal(err)
		}
		if err := e.s.Purge(e.ctx, time.Hour); err != nil {
			e.Fatalf("Purge: %v", err)
		}
		for _, key := range []string{"app/old", "app/new"} {
			if _, ok, err := e.s.Outcome(e.ctx, key, 0); err != nil || !ok {
				e.Errorf("Outcome of %s after purging >1h = %v, %v", key, ok, err)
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
		// Early break returns its connection cleanly.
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

	// Streams lists the streams of a type in UTF-8 byte order of their ids.
	"StreamsListsTheStreamsOfAType": func(e *env) {
		ids := []string{"b", "a/2", "a/1", "A", "é", "a"}
		for _, id := range ids {
			e.append(id, 0, 1)
		}
		last := e.append("a/1", 1, 2)[1]
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "savings", ID: "a/3"},
			Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}}}}, nil); err != nil {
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
			e.Errorf("a/1 = %+v, want version 3, updated at %v", infos[0], last.RecordedAt)
		}
	},

	// Snapshots are kept per stateVersion (latest wins), and LoadFromSnapshot
	// loads the snapshot together with its tail events in one round trip.
	"SnapshotsAndLoadFromSnapshot": func(e *env) {
		e.append("1", 0, 6)
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), "v1", 0); err != nil || ok {
			e.Fatalf("LoadSnapshot of none = %v, %v", ok, err)
		}
		// LoadFromSnapshot without a snapshot returns all events.
		snap, ok, tail, err := e.s.LoadFromSnapshot(e.ctx, ref("1"), "v1", 0)
		if err != nil || ok || len(tail) != 6 || tail[0].Version != 1 || tail[5].Version != 6 {
			e.Fatalf("LoadFromSnapshot(no snap) = %+v, %v, len %d, %v", snap, ok, len(tail), err)
		}
		save := func(stateVersion string, version uint64, data string) {
			e.Helper()
			if err := e.saveSnapshot("1", 6, stateVersion, store.Snapshot{Version: version, Data: []byte(data)}); err != nil {
				e.Fatalf("storing a snapshot: %v", err)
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
					e.Errorf("LoadSnapshot(%s, upTo %d) = %+v, want none", stateVersion, upTo, got)
				}
				return
			}
			if !ok || got.Version != version || string(got.Data) != data {
				e.Errorf("LoadSnapshot(%s, upTo %d) = %+v, %v; want %q at version %d", stateVersion, upTo, got, ok, data, version)
			}
		}
		save("v1", 4, "four")
		want("v1", 0, 4, "four")
		want("v1", 4, 4, "four")
		want("v1", 3, 0, "")
		want("v2", 0, 0, "")

		// LoadFromSnapshot returns snapshot at v4 + tail versions 5 and 6.
		snap, ok, tail, err = e.s.LoadFromSnapshot(e.ctx, ref("1"), "v1", 0)
		if err != nil || !ok || snap.Version != 4 || string(snap.Data) != "four" ||
			len(tail) != 2 || tail[0].Version != 5 || tail[1].Version != 6 {
			e.Errorf("LoadFromSnapshot(upTo=0) = %+v, %v, %+v, %v", snap, ok, tail, err)
		}
		// upTo=5 returns snapshot at v4 + version 5 only.
		snap, ok, tail, err = e.s.LoadFromSnapshot(e.ctx, ref("1"), "v1", 5)
		if err != nil || !ok || snap.Version != 4 || len(tail) != 1 || tail[0].Version != 5 {
			e.Errorf("LoadFromSnapshot(upTo=5) = %+v, %v, %+v, %v", snap, ok, tail, err)
		}
		// upTo=3 is before the v4 snapshot, so returns no snapshot + versions 1..3.
		snap, ok, tail, err = e.s.LoadFromSnapshot(e.ctx, ref("1"), "v1", 3)
		if err != nil || ok || len(tail) != 3 || tail[0].Version != 1 || tail[2].Version != 3 {
			e.Errorf("LoadFromSnapshot(upTo=3) = %+v, %v, %+v, %v", snap, ok, tail, err)
		}

		// Earlier snapshot does not replace newer; newer replaces older.
		save("v1", 2, "two")
		want("v1", 0, 4, "four")
		save("v1", 6, "six")
		want("v1", 0, 6, "six")
		snap, ok, tail, err = e.s.LoadFromSnapshot(e.ctx, ref("1"), "v1", 0)
		if err != nil || !ok || snap.Version != 6 || len(tail) != 0 {
			e.Errorf("LoadFromSnapshot(at head) = %+v, %v, len %d, %v", snap, ok, len(tail), err)
		}
		save("v2", 1, "other")
		want("v2", 0, 1, "other")
		want("v1", 0, 6, "six")
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("2"), "v1", 0); err != nil || ok {
			e.Errorf("LoadSnapshot of another stream = %v, %v", ok, err)
		}
	},

	// A deleted stream's events, snapshots, and unique claims are gone,
	// future appends fail with ErrDeleted, and re-delete is idempotent.
	"DeleteRemovesAStreamForGood": func(e *env) {
		gone := e.append("1", 0, 2)
		kept := e.append("2", 0, 1)
		if err := e.saveSnapshot("1", 2, "v1", store.Snapshot{Version: 2, Data: []byte("two")}); err != nil {
			e.Fatal(err)
		}
		if _, err := e.s.Append(e.ctx, keyed(events("3", 0, 1), "app/k"), nil); err != nil {
			e.Fatal(err)
		}
		e.readable(4)

		// Refused while a named follower has not passed stream 1's last event
		// on its shard.
		sh := gone[0].Shard
		e.reactShard(e.s, "ledger", sh, 1)
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); !errors.Is(err, store.ErrBehind) {
			e.Fatalf("Delete while follower is behind = %v, want ErrBehind", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 2 {
			e.Fatalf("after refused Delete the stream has %d events, %v; want 2", len(got), err)
		}
		// Advance ledger past gone[1].Seq on sh, then Delete succeeds.
		for !e.reached("ledger", gone[1].Key()) {
			e.reactShard(e.s, "ledger", sh, 1)
		}
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); err != nil {
			e.Fatalf("Delete: %v", err)
		}
		// Re-deleting an already-deleted stream is idempotent.
		if err := e.s.Delete(e.ctx, ref("1"), []string{"ledger"}); err != nil {
			e.Errorf("re-Delete = %v, want nil", err)
		}
		if got, err := store.Collect(e.s.Load(e.ctx, ref("1"), store.Range{})); err != nil || len(got) != 0 {
			e.Errorf("the deleted stream has %d events, %v", len(got), err)
		}
		if _, ok, err := e.s.LoadSnapshot(e.ctx, ref("1"), "v1", 0); err != nil || ok {
			e.Errorf("the deleted stream has a snapshot: %v, %v", ok, err)
		}
		for _, r := range gone {
			if _, err := e.s.Event(e.ctx, r.Key()); !errors.Is(err, store.ErrUnknownPosition) {
				e.Errorf("Event at a deleted stream's key = %v, want ErrUnknownPosition", err)
			}
		}
		for _, expected := range []uint64{0, 2} {
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), nil); !errors.Is(err, store.ErrDeleted) {
				e.Errorf("fast Append to deleted stream after version %d = %v, want ErrDeleted", expected, err)
			}
			if _, err := e.s.Append(e.ctx, events("1", expected, 2), nil); !errors.Is(err, store.ErrDeleted) {
				e.Errorf("fast multi-event Append to deleted stream after version %d = %v, want ErrDeleted", expected, err)
			}
			if _, err := e.s.Append(e.ctx, events("1", expected, 1), none); !errors.Is(err, store.ErrDeleted) {
				e.Errorf("full Append to deleted stream after version %d = %v, want ErrDeleted", expected, err)
			}
		}
		both := store.Append{Writes: []store.Write{
			{Stream: ref("2"), Expected: 1, Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}}},
			{Stream: ref("1"), Expected: 0},
		}}
		if _, err := e.s.Append(e.ctx, both, nil); !errors.Is(err, store.ErrDeleted) {
			e.Errorf("Append of no event to a deleted stream = %v, want ErrDeleted", err)
		}
		// Other streams and outcomes are intact.
		if got, err := store.Collect(e.s.Load(e.ctx, ref("2"), store.Range{})); err != nil || len(got) != 1 {
			e.Errorf("another stream has %d events, %v; want 1", len(got), err)
		}
		rest, _, err := e.s.ReadAfter(e.ctx, nil, nil, 100)
		if err != nil || len(rest) != 2 || !slices.ContainsFunc(rest, func(r store.Record) bool { return r.Key() == kept[0].Key() }) {
			e.Errorf("ReadAfter = %v, %v; want the 2 remaining events", eventKeys(rest), err)
		}
		if _, ok, err := e.s.Outcome(e.ctx, "app/k", 0); err != nil || !ok {
			e.Errorf("another stream's command outcome = %v, %v; want it kept", ok, err)
		}
		// Deleting a stream with no events still marks it deleted.
		if err := e.s.Delete(e.ctx, ref("never"), nil); err != nil {
			e.Fatalf("Delete of a stream with no events: %v", err)
		}
		if _, err := e.s.Append(e.ctx, events("never", 0, 1), nil); !errors.Is(err, store.ErrDeleted) {
			e.Errorf("Append to a stream deleted before its first event = %v, want ErrDeleted", err)
		}
	},
}
