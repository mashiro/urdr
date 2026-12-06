package sql_test

import (
	"context"
	"database/sql"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	urdrsql "github.com/mashiro/urdr/store/sql"
)

// These tests are of the spans the adapter starts with a Signal and
// Leases given to it, and of the statements an instrumented driver
// reports under them. The urdr package's tests check the spans of an
// application, on store/postgres.

// wait is how long these tests wait for what should happen.
const wait = 20 * time.Second

// traced is a provider that records the spans started with it.
type traced struct {
	spans *tracetest.SpanRecorder
	tp    *sdktrace.TracerProvider
}

func newTraced() traced {
	spans := tracetest.NewSpanRecorder()
	return traced{spans, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))}
}

// named returns the ended spans with the name.
func (tr traced) named(name string) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan
	for _, s := range tr.spans.Ended() {
		if s.Name() == name {
			out = append(out, s)
		}
	}
	return out
}

// span waits for an ended span with the name that ok accepts.
func (tr traced) span(t *testing.T, name string, ok func(sdktrace.ReadOnlySpan) bool) sdktrace.ReadOnlySpan {
	t.Helper()
	var found sdktrace.ReadOnlySpan
	eventually(t, "a span "+name, func() bool {
		for _, s := range tr.named(name) {
			if ok == nil || ok(s) {
				found = s
				return true
			}
		}
		return false
	})
	return found
}

// statements returns the statements the driver reported directly under
// the span.
func (tr traced) statements(parent sdktrace.ReadOnlySpan) []string {
	var out []string
	for _, s := range tr.spans.Ended() {
		if s.InstrumentationScope().Name == "github.com/exaring/otelpgx" && s.Parent().SpanID() == parent.SpanContext().SpanID() {
			out = append(out, s.Name())
		}
	}
	return out
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("after %v, not yet: %s", wait, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func attr(s sdktrace.ReadOnlySpan, key string) attribute.Value {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value
		}
	}
	return attribute.Value{}
}

// tells reports whether the span names the notice.
func tells(n coord.Notice) func(sdktrace.ReadOnlySpan) bool {
	return func(s sdktrace.ReadOnlySpan) bool {
		return slices.Contains(attr(s, "urdr.notices").AsStringSlice(), n.String())
	}
}

func isRoot(s sdktrace.ReadOnlySpan) bool { return !s.Parent().IsValid() }

func linksTo(s sdktrace.ReadOnlySpan, to trace.SpanContext) bool {
	return slices.ContainsFunc(s.Links(), func(l sdktrace.Link) bool { return l.SpanContext.Equal(to) })
}

// listen runs the store's Listen until the test ends, in a context with
// no span, as urdr's Run calls it, and returns what it tells of once it
// is listening.
func listen(t *testing.T, s *urdrsql.Store) <-chan coord.Notice {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	notices := make(chan coord.Notice, 1024)
	done := make(chan error, 1)
	go func() {
		done <- s.Listen(ctx, func(n coord.Notice) {
			select {
			case notices <- n:
			default:
			}
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case n := <-notices:
		if n != coord.NoticeListening {
			t.Fatalf("the first notice is %v, want NoticeListening", n)
		}
	case err := <-done:
		done <- err
		t.Fatalf("Listen returned %v before it was listening", err)
	case <-time.After(wait):
		t.Fatal("Listen did not say it was listening")
	}
	return notices
}

// told waits until the Listen has told of each of the notices, in any
// order.
func told(t *testing.T, notices <-chan coord.Notice, want ...coord.Notice) {
	t.Helper()
	deadline := time.After(wait)
	for len(want) > 0 {
		select {
		case got := <-notices:
			want = slices.DeleteFunc(want, func(n coord.Notice) bool { return n == got })
		case <-deadline:
			t.Fatalf("Listen did not tell of %v within %v", want, wait)
		}
	}
}

// sequenced waits until the log has n events to read.
func sequenced(t *testing.T, s *urdrsql.Store, n int) {
	t.Helper()
	eventually(t, "the events are sequenced", func() bool {
		records, _, err := s.ReadAfter(t.Context(), 0, n+1)
		if err != nil {
			t.Fatal(err)
		}
		return len(records) == n
	})
}

// What a store publishes to its Signal has a span, "urdr.notify", linked
// to the span the change was made in, and what the Signal brings a
// Listen has one, "urdr.notified": each a trace of its own.
func TestNoticesAreTracedWhenPublishedAndReceived(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		tr := newTraced()
		hub := &coordtest.Hub{}
		migrated(t, d)
		listening, writing := d.open(urdrsql.WithSignal(hub), urdrsql.WithLeases(hub)), d.open(urdrsql.WithSignal(hub), urdrsql.WithLeases(hub))
		listening.Trace(tr.tp)
		writing.Trace(tr.tp)
		// The first to listen holds the sequencer's lease; the other
		// listens too, and leaves its events to it.
		notices := listen(t, listening)
		eventually(t, "the sequencer holds its lease", func() bool { return hub.Granted.Load() > 0 })
		listen(t, writing)

		// Changed in a span, as a command's transaction is.
		ctx, request := tr.tp.Tracer("test").Start(t.Context(), "request")
		if _, err := writing.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
			t.Fatal(err)
		}
		if _, err := writing.Append(ctx, write("a", 0), none); err != nil {
			t.Fatal(err)
		}
		request.End()
		told(t, notices, coord.NoticeRequested, coord.NoticeEvents)

		sent := tr.span(t, "urdr.notify", tells(coord.NoticeRequested))
		if !isRoot(sent) || sent.SpanKind() != trace.SpanKindProducer || !linksTo(sent, request.SpanContext()) {
			t.Errorf("urdr.notify has the parent %v, the kind %v and the links %v, want none, a producer and a link to the span of the change",
				sent.Parent(), sent.SpanKind(), sent.Links())
		}
		received := tr.span(t, "urdr.notified", tells(coord.NoticeRequested))
		if !isRoot(received) || received.SpanKind() != trace.SpanKindConsumer {
			t.Errorf("urdr.notified has the parent %v and the kind %v, want none and a consumer", received.Parent(), received.SpanKind())
		}
		// The events are announced once they are sequenced, by the
		// process that sequenced them, and the transaction that appended
		// them tells the sequencer's process through the Signal: neither
		// is in the trace of the change.
		for _, n := range []coord.Notice{coord.NoticeEvents, coord.NoticeCommitted} {
			if sent := tr.span(t, "urdr.notify", tells(n)); !isRoot(sent) {
				t.Errorf("urdr.notify of %v has the parent %v, want none", n, sent.Parent())
			}
		}
		tr.span(t, "urdr.notified", tells(coord.NoticeEvents))
		for _, s := range tr.named("urdr.notified") {
			ns := attr(s, "urdr.notices").AsStringSlice()
			if len(ns) == 0 || slices.Contains(ns, coord.NoticeCommitted.String()) {
				t.Errorf("a urdr.notified span names the notices %v, want what Listen told of", ns)
			}
		}
	})
}

// Only what a Signal brought has a span: with a Signal that loses every
// notice, the polls find what another process changed, and what they
// find is told of without one.
func TestWhatAPollFindsHasNoNotifiedSpan(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		tr := newTraced()
		signal := &coordtest.LostSignal{}
		migrated(t, d)
		listening, writing := d.open(urdrsql.WithSignal(signal)), d.open(urdrsql.WithSignal(signal))
		listening.Trace(tr.tp)
		writing.Trace(tr.tp)
		notices := listen(t, listening)
		if _, err := writing.Request(t.Context(), store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
			t.Fatal(err)
		}
		appendOne(t, writing, "a", 0)
		told(t, notices, coord.NoticeRequested, coord.NoticeEvents)
		// Both went to the Signal, which brought neither.
		tr.span(t, "urdr.notify", tells(coord.NoticeRequested))
		tr.span(t, "urdr.notify", tells(coord.NoticeEvents))
		if signal.Published.Load() == 0 {
			t.Fatal("nothing was published to the Signal: the store did not use it")
		}
		if received := tr.named("urdr.notified"); len(received) > 0 {
			t.Errorf("%d urdr.notified spans, the first of %v, with a Signal that brought nothing: want none", len(received), attr(received[0], "urdr.notices").AsStringSlice())
		}
	})
}

// statementCounter counts the statements a pool runs, and reports them
// as otelpgx does.
type statementCounter struct {
	pgx.QueryTracer
	n atomic.Int64
}

func (c *statementCounter) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return c.QueryTracer.TraceQueryStart(ctx, conn, data)
}

// instrumented opens the adapter on a database of the test's own whose
// pool reports its statements to the provider, as an application's does
// with otelpgx, with a Signal and Leases that work.
func instrumented(t *testing.T, tr traced) (*urdrsql.Store, *statementCounter) {
	t.Helper()
	statements := &statementCounter{QueryTracer: otelpgx.NewTracer(otelpgx.WithTracerProvider(tr.tp))}
	pool := postgrestest.Pool(t, func(cfg *pgxpool.Config) { cfg.ConnConfig.Tracer = statements })
	db := stdlib.OpenDBFromPool(pool)
	t.Cleanup(func() { _ = db.Close() })
	hub := &coordtest.Hub{}
	s := urdrsql.New(db, postgres.Dialect, urdrsql.WithSignal(hub), urdrsql.WithLeases(hub))
	s.Trace(tr.tp)
	if err := s.Migrate(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	return s, statements
}

// A round's span is the parent of the statements the round runs: the
// sequencer's, a projection's and a reactor's.
func TestARoundsSpanIsTheParentOfItsStatements(t *testing.T) {
	t.Parallel()
	tr := newTraced()
	s, _ := instrumented(t, tr)
	listen(t, s)
	r := appendOne(t, s, "a", 0)
	sequenced(t, s, 1)
	if n, _, err := s.Advance(t.Context(), "ledger", 10, none); err != nil || n != 1 {
		t.Fatalf("Advance = %d, %v", n, err)
	}
	_, done, _, err := s.React(t.Context(), "bonus", 10, func(_ context.Context, rs []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
		return len(rs), nil, nil
	})
	if err != nil || done != 1 {
		t.Fatalf("React was done with %d events, %v", done, err)
	}

	numbered := tr.span(t, "urdr.sequence", func(s sdktrace.ReadOnlySpan) bool { return attr(s, "urdr.events").AsInt64() == 1 })
	// The log's row, the events to number, and what numbers them.
	if got := tr.statements(numbered); len(got) < 3 {
		t.Errorf("urdr.sequence is the parent of the statements %q, want those of its round", got)
	}
	at := func(s sdktrace.ReadOnlySpan) bool { return attr(s, "urdr.position").AsInt64() == int64(r.Position) }
	for _, name := range []string{"urdr.advance ledger", "urdr.advance bonus"} {
		round := tr.span(t, name, at)
		// The read, and what records the position.
		if got := tr.statements(round); len(got) < 2 {
			t.Errorf("%s is the parent of the statements %q, want those of its round", name, got)
		}
	}
	// The reactor's round took its lease from the Leases.
	for _, name := range []string{"urdr.lease.acquire", "urdr.lease.release"} {
		round := tr.span(t, "urdr.advance bonus", at)
		tr.span(t, name, func(s sdktrace.ReadOnlySpan) bool { return s.Parent().SpanID() == round.SpanContext().SpanID() })
	}
}

// The looks that find nothing to do start no span: Listen's polls and
// the sequencer's go on for as long as the process runs, and an
// instrumented driver reports each of their statements under whatever
// span is around them.
func TestAnIdleStoresLooksStartNoSpan(t *testing.T) {
	t.Parallel()
	tr := newTraced()
	s, statements := instrumented(t, tr)
	listen(t, s)
	before := len(tr.spans.Started())
	started := statements.n.Load()
	eventually(t, "the idle store has looked at the database some more times", func() bool {
		return statements.n.Load() >= started+20
	})
	for _, span := range tr.spans.Started()[before:] {
		if span.InstrumentationScope().Name != "github.com/exaring/otelpgx" {
			t.Errorf("the idle store started the span %s", span.Name())
		} else if span.Parent().IsValid() {
			t.Errorf("the statement %s of an idle store is under a span", span.Name())
		}
	}
}

// What an operator does to a reaction waits for the partition's lease in
// the span it is called in: "urdr.lease.acquire" and
// "urdr.lease.release" are its children.
func TestTakingALeaseIsTracedInTheSpanOfTheCall(t *testing.T) {
	each(t, func(t *testing.T, d database) {
		tr := newTraced()
		hub := &coordtest.Hub{}
		first := migrated(t, d)
		r := appendOne(t, first, "a", 0)
		s := d.open(urdrsql.WithLeases(hub))
		s.Trace(tr.tp)
		if err := first.Migrate(t.Context(), func(ctx context.Context, tx *sql.Tx) error {
			return first.Skip(ctx, tx, "skipper", r.Position, "unlucky")
		}); err != nil {
			t.Fatal(err)
		}
		ctx, operator := tr.tp.Tracer("test").Start(t.Context(), "operator")
		err := s.RetryReaction(ctx, "skipper", r.Position, func(context.Context, store.Record) (func(context.Context, *sql.Tx) error, error) {
			return nil, nil
		})
		operator.End()
		if err != nil {
			t.Fatalf("RetryReaction: %v", err)
		}
		for _, name := range []string{"urdr.lease.acquire", "urdr.lease.release"} {
			span := tr.span(t, name, nil)
			if span.Parent().SpanID() != operator.SpanContext().SpanID() || span.Status().Code == codes.Error {
				t.Errorf("%s has the parent %v and the status %v, want the span of the call and no error", name, span.Parent(), span.Status())
			}
			if got := attr(span, "urdr.lease").AsString(); got == "" {
				t.Errorf("%s names no lease", name)
			}
		}
		if hub.Granted.Load() == 0 {
			t.Error("no lease was given: the store did not use the Leases")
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
