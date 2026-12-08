package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// spanNames records the names of the spans the statements of a wrapped
// driver ran in, as a driver that reports them would report them under.
type spanNames struct {
	mu    sync.Mutex
	names []string
}

func (n *spanNames) saw(ctx context.Context) {
	name := ""
	if s, ok := trace.SpanFromContext(ctx).(sdktrace.ReadOnlySpan); ok {
		name = s.Name()
	}
	n.mu.Lock()
	n.names = append(n.names, name)
	n.mu.Unlock()
}

func (n *spanNames) has(name string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Contains(n.names, name)
}

type tracedDriver struct {
	driver.Driver
	in *spanNames
}

func (d tracedDriver) Open(name string) (driver.Conn, error) {
	c, err := d.Driver.Open(name)
	if err != nil {
		return nil, err
	}
	return tracedConn{Conn: c, in: d.in}, nil
}

type tracedConn struct {
	driver.Conn
	in *spanNames
}

func (c tracedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.in.saw(ctx)
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func (c tracedConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	return c.Conn.(driver.ConnPrepareContext).PrepareContext(ctx, query)
}

func (c tracedConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.in.saw(ctx)
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c tracedConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.in.saw(ctx)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func TestAWrappedDriverRunsTheStatementsInTheStoresSpans(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	in := &spanNames{}
	s, err := Open(filepath.Join(t.TempDir(), "urdr.db"), WithDriver(func(d driver.Driver) driver.Driver {
		return tracedDriver{Driver: d, in: in}
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	spans := tracetest.NewSpanRecorder()
	s.Trace(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// The wrapped driver opens the database as the store's own does.
	var mode string
	if err := s.DB().QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q, %v, want wal", mode, err)
	}
	ref := store.StreamRef{Type: "account", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "opened", Data: []byte{}}}}}}, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	if in.has("urdr.advance ledger") {
		t.Fatal("a statement ran in a round's span before any round")
	}

	n, _, err := s.Advance(ctx, "ledger", 10, false, func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, nil
	})
	if err != nil || n != 1 {
		t.Fatalf("Advance read %d events, %v, want 1", n, err)
	}
	if !in.has("urdr.advance ledger") {
		t.Errorf("the round's statements ran in the spans %q, want some in urdr.advance ledger", in.names)
	}
	read, done, _, _, err := s.React(ctx, "mailer", "mailer", 10, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		return len(records), nil, nil
	})
	if err != nil || read != 1 || done != 1 {
		t.Fatalf("React read %d events and was done with %d, %v, want 1 and 1", read, done, err)
	}
	if !in.has("urdr.advance mailer") {
		t.Errorf("the reactor's statements ran in the spans %q, want some in urdr.advance mailer", in.names)
	}
}

// A round started in a context that holds the notice that woke it, as
// urdr's Run starts it, has the notice as an event of its span, at the
// span's start, with how long the notice waited.
func TestARoundsSpanNamesTheNoticeThatWokeIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, err := Open(filepath.Join(t.TempDir(), "urdr.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	spans := tracetest.NewSpanRecorder()
	s.Trace(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "account", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "opened", Data: []byte{}}}}}}, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	woken := tracing.WithNotice(ctx, coord.NoticeEvents, time.Now().Add(-time.Second))
	n, _, err := s.Advance(woken, "ledger", 10, false, func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) ([]store.Statement, error) {
		return nil, nil
	})
	if err != nil || n != 1 {
		t.Fatalf("Advance read %d events, %v, want 1", n, err)
	}
	read, done, _, _, err := s.React(ctx, "mailer", "mailer", 10, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		return len(records), nil, nil
	})
	if err != nil || read != 1 || done != 1 {
		t.Fatalf("React read %d events and was done with %d, %v, want 1 and 1", read, done, err)
	}
	for _, span := range spans.Ended() {
		events := span.Events()
		switch span.Name() {
		case "urdr.advance ledger":
			if len(events) != 1 || events[0].Name != "urdr.notified" || !events[0].Time.Equal(span.StartTime()) {
				t.Fatalf("the round woken by a notice has the events %+v, want urdr.notified at its start %v", events, span.StartTime())
			}
			var notices []string
			var waited float64
			for _, kv := range events[0].Attributes {
				switch kv.Key {
				case "urdr.notices":
					notices = kv.Value.AsStringSlice()
				case "urdr.waited":
					waited = kv.Value.AsFloat64()
				}
			}
			if !slices.Equal(notices, []string{coord.NoticeEvents.String()}) || waited < 1 {
				t.Errorf("urdr.notified names the notices %v and waited %vs, want events and at least 1s", notices, waited)
			}
		case "urdr.advance mailer":
			if len(events) > 0 {
				t.Errorf("a round no notice woke has the events %+v, want none", events)
			}
		case "urdr.notified":
			t.Error("a span named urdr.notified, want none: a notice is an event of the work it wakes")
		}
	}
	if len(spans.Ended()) < 2 {
		t.Errorf("%d spans ended, want the two rounds'", len(spans.Ended()))
	}
}
