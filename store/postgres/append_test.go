package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// An append's positions grow in the order of its writes and their
// events, whatever order its streams are inserted in, and the outcome
// records the last.
func TestAppendsPositionsGrowInItsOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	z, b := store.StreamRef{Type: "account", ID: "z"}, store.StreamRef{Type: "account", ID: "b"}
	a := store.Append{
		Writes: []store.Write{
			{Stream: z, Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}, {Case: "opened", Data: []byte{2}}}},
			{Stream: b, Events: []store.NewEvent{{Case: "opened", Data: []byte{3}}}},
		},
		Outcome: &store.Outcome{Key: "k", Command: "x.v1.Open", Streams: []store.StreamVersion{{Stream: z}, {Stream: b}}},
	}
	records, err := s.Append(ctx, a, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || records[0].Stream != z || records[2].Stream != b {
		t.Fatalf("records = %+v, want z's two then b's", records)
	}
	for i := 1; i < len(records); i++ {
		if records[i-1].Position >= records[i].Position {
			t.Errorf("positions %d then %d do not grow", records[i-1].Position, records[i].Position)
		}
	}
	o, ok, err := s.Outcome(ctx, "k", 0)
	if err != nil || !ok || o.Position != records[2].Position || len(o.Streams) != 2 || o.Streams[0].Version != 2 || o.Streams[1].Version != 1 {
		t.Errorf("Outcome = %+v, %v, %v; want the last position, %d, and the versions 2 and 1", o, ok, err, records[2].Position)
	}
	for _, r := range records {
		got, err := s.Event(ctx, r.Position)
		if err != nil || got.Stream != r.Stream || got.Version != r.Version || !got.RecordedAt.Equal(r.RecordedAt) {
			t.Errorf("Event(%d) = %+v, %v; want %+v", r.Position, got, err, r)
		}
	}
}

// A Delete that finds, once the appends in progress have ended, that one
// appended an event a follower has not passed leaves the stream deleted,
// refusing commands, with its events; a later Delete deletes them.
func TestDeleteBehindAnAppendInProgressLeavesTheStreamDeleted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	stream := store.StreamRef{Type: "account", ID: "1"}
	one := func(expected uint64) store.Append {
		return store.Append{Writes: []store.Write{{Stream: stream, Expected: expected, Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}}}}}
	}
	pass := func(n int) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for passed := 0; passed < n; {
			got, _, err := s.Advance(ctx, "ledger", n-passed, false, func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) ([]store.Statement, error) {
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			passed += got
			if time.Now().After(deadline) {
				t.Fatalf("the projection passed %d events, want %d", passed, n)
			}
		}
	}
	count := func(q string) int {
		t.Helper()
		var n int
		if err := s.DB().QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if _, err := s.Append(ctx, one(0), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	pass(1)

	inserted, release := make(chan struct{}), make(chan struct{})
	appended := make(chan error, 1)
	go func() {
		_, err := s.Append(ctx, one(1), store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error {
			close(inserted)
			<-release
			return nil
		}})
		appended <- err
	}()
	<-inserted
	deleted := make(chan error, 1)
	go func() { deleted <- s.Delete(ctx, stream, []string{"ledger"}) }()
	for count(`SELECT count(*) FROM urdr_deleted`) == 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-deleted:
		t.Fatalf("Delete returned %v before the append in progress ended", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-appended; err != nil {
		t.Fatalf("the append in progress = %v", err)
	}
	if err := <-deleted; !errors.Is(err, store.ErrBehind) {
		t.Fatalf("Delete = %v, want ErrBehind", err)
	}
	if n := count(`SELECT count(*) FROM urdr_events`); n != 2 {
		t.Errorf("after ErrBehind the stream has %d events, want 2", n)
	}
	if _, err := s.Append(ctx, one(2), store.Inline{}); !errors.Is(err, store.ErrDeleted) {
		t.Errorf("Append to the stream = %v, want ErrDeleted", err)
	}
	pass(1)
	if err := s.Delete(ctx, stream, []string{"ledger"}); err != nil {
		t.Fatalf("Delete again: %v", err)
	}
	if n := count(`SELECT count(*) FROM urdr_events`); n != 0 {
		t.Errorf("after Delete the stream has %d events", n)
	}
	if n := count(`SELECT count(*) FROM urdr_gone`); n != 2 {
		t.Errorf("urdr_gone has %d rows, want the 2 events'", n)
	}
}

// appendSpans returns the urdr.append spans the recorder ended, each as
// the number of statements it sent after the events' and whether it sent
// them in a pipeline.
func appendSpans(rec *tracetest.SpanRecorder) (out []string) {
	for _, s := range rec.Ended() {
		if s.Name() != "urdr.append" {
			continue
		}
		var n int64
		var pipelined bool
		for _, a := range s.Attributes() {
			switch a.Key {
			case "urdr.statements":
				n = a.Value.AsInt64()
			case "urdr.pipelined":
				pipelined = a.Value.AsBool()
			}
		}
		out = append(out, fmt.Sprintf("%d %v", n, pipelined))
	}
	return out
}

// An append whose inline has statements alone sends them in a pipeline
// with the events', and one with inline.Tx in a transaction; its span
// says which, and how many statements went with the events'.
func TestAnAppendsSpanSaysWhetherItWasPipelined(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	rec := tracetest.NewSpanRecorder()
	s.Trace(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `CREATE TABLE seen (position bigint PRIMARY KEY, recorded_at timestamptz NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	queue := func(_ context.Context, rs []store.Record) ([]store.Statement, error) {
		var out []store.Statement
		for _, r := range rs {
			out = append(out, store.Statement{Query: `INSERT INTO seen (position, recorded_at) VALUES ($1, $2)`, Args: []any{r.Position, r.RecordedAt}})
		}
		return out, nil
	}
	two := func(id string) store.Append {
		return store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "account", ID: id},
			Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}, {Case: "deposited", Data: []byte{2}}}}}}
	}
	if _, err := s.Append(ctx, two("1"), store.Inline{Queue: queue}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, two("2"), store.Inline{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, two("3"), store.Inline{Queue: queue, Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	if got, want := appendSpans(rec), []string{"2 true", "0 true", "2 false"}; !slices.Equal(got, want) {
		t.Errorf("urdr.append spans = %q, want %q", got, want)
	}
	var n int
	if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM seen JOIN urdr_events USING (position, recorded_at)`).Scan(&n); err != nil || n != 4 {
		t.Errorf("rows matching their events = %d, %v; want 4", n, err)
	}
}

// On a database whose sessions' transactions are not READ COMMITTED by
// default, an append runs in a READ COMMITTED transaction: the pipeline's
// implicit one is refused, rolled back, and not tried again.
func TestAnAppendIsReadCommittedWhateverTheDefault(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := postgrestest.Pool(t).Config().Copy()
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "repeatable read"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s := postgres.New(pool)
	rec := tracetest.NewSpanRecorder()
	s.Trace(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	var seen []uint64
	queue := func(_ context.Context, rs []store.Record) ([]store.Statement, error) {
		seen = append(seen, rs[0].Position)
		return []store.Statement{{Query: `SELECT 1`}}, nil
	}
	stream := store.StreamRef{Type: "account", ID: "1"}
	for v := range uint64(2) {
		a := store.Append{Writes: []store.Write{{Stream: stream, Expected: v, Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}}}}}
		if _, err := s.Append(ctx, a, store.Inline{Queue: queue}); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := appendSpans(rec), []string{"1 false", "1 false"}; !slices.Equal(got, want) {
		t.Errorf("urdr.append spans = %q, want %q", got, want)
	}
	if len(seen) != 2 {
		t.Errorf("Queue was called %d times, want once for each append", len(seen))
	}
	if got, err := store.Collect(s.Load(ctx, stream, store.Range{})); err != nil || len(got) != 2 {
		t.Errorf("the stream has %d events, %v; want 2", len(got), err)
	}
}
