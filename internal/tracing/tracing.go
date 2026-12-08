// Package tracing is what urdr and its adapters share for the spans of
// the work that no request's span is around: the tracer an adapter is
// given after it was made, and the spans of a follower's rounds and of
// the notices.
package tracing

import (
	"context"
	"encoding/hex"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// Scope is the name urdr's tracer and meter carry, the adapters' too.
const Scope = "github.com/mashiro/urdr"

// maxLinks bounds the links of one span.
const maxLinks = 32

// Tracer is an adapter's tracer: the global provider's until Use gives
// another, which may happen while the adapter's goroutines already run.
// The zero value, and a nil *Tracer, are ready to use.
type Tracer struct {
	t atomic.Pointer[trace.Tracer]
}

// Use takes the tracer from the provider from now on.
func (t *Tracer) Use(tp trace.TracerProvider) {
	tr := tp.Tracer(Scope)
	t.t.Store(&tr)
}

func (t *Tracer) tracer() trace.Tracer {
	if t == nil {
		return otel.GetTracerProvider().Tracer(Scope)
	}
	if tr := t.t.Load(); tr != nil {
		return *tr
	}
	// The global provider's tracer follows the provider set later.
	tr := otel.GetTracerProvider().Tracer(Scope)
	t.t.CompareAndSwap(nil, &tr)
	return *t.t.Load()
}

// Start starts a span.
func (t *Tracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	return t.tracer().Start(ctx, name, opts...)
}

// End ends the span, marked as failed when err is not nil.
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// Detached returns ctx without the span it holds, so that the spans
// started in it are traces of their own: for work that goes on for as
// long as the process runs, whatever span it was started in.
func Detached(ctx context.Context) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
}

// Remote returns the span a stored W3C traceparent names.
func Remote(traceparent string) trace.SpanContext {
	if traceparent == "" {
		return trace.SpanContext{}
	}
	// Fast path for standard 55-byte W3C traceparent: 00-<32hex>-<16hex>-<2hex>.
	if len(traceparent) == 55 && traceparent[0] == '0' && traceparent[1] == '0' &&
		traceparent[2] == '-' && traceparent[35] == '-' && traceparent[52] == '-' {
		var tid trace.TraceID
		var sid trace.SpanID
		var flags [1]byte
		if _, err := hex.Decode(tid[:], []byte(traceparent[3:35])); err == nil && tid.IsValid() {
			if _, err := hex.Decode(sid[:], []byte(traceparent[36:52])); err == nil && sid.IsValid() {
				if _, err := hex.Decode(flags[:], []byte(traceparent[53:55])); err == nil {
					return trace.NewSpanContext(trace.SpanContextConfig{
						TraceID:    tid,
						SpanID:     sid,
						TraceFlags: trace.TraceFlags(flags[0]),
						Remote:     true,
					})
				}
			}
		}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent})
	return trace.SpanContextFromContext(ctx)
}

// Projection names a background projection.
func Projection(name string) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("urdr.projection", name)}
}

// Reactor names a reactor, and its partition, from the name it records
// its position under (a partition's is "<reactor>#<i>/<n>").
func Reactor(name string) []attribute.KeyValue {
	if reactor, part, ok := strings.Cut(name, "#"); ok {
		index, _, _ := strings.Cut(part, "/")
		if i, err := strconv.Atoi(index); err == nil {
			return []attribute.KeyValue{attribute.String("urdr.reactor", reactor), attribute.Int("urdr.partition", i)}
		}
	}
	return []attribute.KeyValue{attribute.String("urdr.reactor", name)}
}

// Kind is what a follower is: it says which attributes name it.
type Kind int

// The kinds of followers.
const (
	KindProjection Kind = iota
	KindReactor
)

// attrs names the follower of the kind.
func (k Kind) attrs(name string) []attribute.KeyValue {
	if k == KindReactor {
		return Reactor(name)
	}
	return Projection(name)
}

// named is how a follower's span of one sort starts.
type named struct {
	name string
	opts []trace.SpanStartOption
}

type namedKey struct {
	span string
	kind Kind
	name string
	root bool
}

// starts holds what Named made, for as long as the process runs: there
// are as many as the application has projections and reactor partitions.
var starts struct {
	mu sync.RWMutex
	m  map[namedKey]named
}

// Named returns how a span of a follower starts: its name,
// "<span> <name>", and the options that give it the attributes naming
// the follower (and no parent, when root). They are made once for each
// follower, so that starting such a span costs no more than the tracer
// does, which is nothing to speak of without an SDK; what else the span
// says is set once it is known to be recording. The caller does not
// change the options.
func Named(span string, kind Kind, name string, root bool) (string, []trace.SpanStartOption) {
	key := namedKey{span: span, kind: kind, name: name, root: root}
	starts.mu.RLock()
	n, ok := starts.m[key]
	starts.mu.RUnlock()
	if ok {
		return n.name, n.opts
	}
	n = named{name: span + " " + name, opts: []trace.SpanStartOption{trace.WithAttributes(kind.attrs(name)...)}}
	if root {
		n.opts = append(n.opts, trace.WithNewRoot())
	}
	// No room to append in: a caller that adds an option copies them.
	n.opts = n.opts[:len(n.opts):len(n.opts)]
	starts.mu.Lock()
	defer starts.mu.Unlock()
	if starts.m == nil {
		starts.m = map[namedKey]named{}
	}
	if had, ok := starts.m[key]; ok {
		return had.name, had.opts
	}
	starts.m[key] = n
	return n.name, n.opts
}

// Round is the span of one round of a follower that has events to read:
// "urdr.advance <name>".
type Round struct {
	span trace.Span
}

// Advance starts the span of a round of the follower of the kind, under
// the name it records its position under: a trace of its own, whatever
// span ctx holds. An adapter starts it once it knows there are events to
// read, so that the rounds that find none leave no span; since is when
// the round began when that was before (the read that found the
// events), or zero. The notice that woke the round (WithNotice) is an
// event of the span, at the span's start, since it came before.
func Advance(ctx context.Context, t *Tracer, kind Kind, name string, since time.Time) (context.Context, Round) {
	spanName, opts := Named("urdr.advance", kind, name, true)
	w, woken := ctx.Value(noticeKey{}).(told)
	if woken && since.IsZero() {
		since = time.Now()
	}
	if !since.IsZero() {
		opts = append(opts, trace.WithTimestamp(since))
	}
	ctx, span := t.Start(ctx, spanName, opts...)
	if woken {
		Notified(span, w.notice, w.at, since)
	}
	return ctx, Round{span: span}
}

// Read records the events the round read: how many, the position of the
// last, whether committed events are held back, and links to the
// commands that appended them.
func (r Round) Read(records []store.Record, held bool) {
	if !r.span.IsRecording() {
		return
	}
	r.span.SetAttributes(attribute.Int("urdr.events", len(records)))
	if held {
		r.span.SetAttributes(attribute.Bool("urdr.held", true))
	}
	if len(records) == 0 {
		return
	}
	r.span.SetAttributes(attribute.Int64("urdr.position", int64(records[len(records)-1].Position)))
	seen, links := "", 0
	for _, rec := range records {
		// The events of one command follow each other.
		if rec.TraceContext == seen {
			continue
		}
		seen = rec.TraceContext
		if sc := Remote(rec.TraceContext); sc.IsValid() {
			r.span.AddLink(trace.Link{SpanContext: sc})
			if links++; links == maxLinks {
				return
			}
		}
	}
}

// Statements records how many statements the round's handlers queued,
// which the adapter runs after them, before it records the position.
func (r Round) Statements(n int) {
	if r.span.IsRecording() {
		r.span.SetAttributes(attribute.Int("urdr.statements", n))
	}
}

// End ends the round's span, failed when err is not nil.
func (r Round) End(err error) {
	End(r.span, err)
}

// Notices names the notices.
func Notices(ns []coord.Notice) attribute.KeyValue {
	names := make([]string, len(ns))
	for i, n := range ns {
		names[i] = n.String()
	}
	return attribute.StringSlice("urdr.notices", names)
}

// noticeKey is the context key of the notice WithNotice put there.
type noticeKey struct{}

// told is a notice and when it came.
type told struct {
	notice coord.Notice
	at     time.Time
}

// WithNotice returns ctx with the notice that woke the work about to
// run in it, which came at the time at: the round Advance then starts in
// it has the event Notified adds.
func WithNotice(ctx context.Context, n coord.Notice, at time.Time) context.Context {
	return context.WithValue(ctx, noticeKey{}, told{notice: n, at: at})
}

// WithoutNotice returns ctx without the notice WithNotice put there: for
// another round in the same step, which the notice did not wake.
func WithoutNotice(ctx context.Context) context.Context {
	if _, ok := ctx.Value(noticeKey{}).(told); !ok {
		return ctx
	}
	return context.WithValue(ctx, noticeKey{}, nil)
}

// Notified adds the event "urdr.notified" to the span of work a notice
// woke: the notice, at the time it came. A notice has no span of its
// own, which would be a trace of one span for each; where it shows is on
// the work it woke, after the "urdr.notify" that published it.
//
// A span that started at the time start, after the notice came, has the
// event at its start, since some backends do not show an event outside
// its span, and the time from the notice to the start, in seconds, in
// the event's "urdr.waited". Pass the zero time for a span the notice
// came in.
func Notified(span trace.Span, n coord.Notice, at, start time.Time) {
	if !span.IsRecording() {
		return
	}
	attrs := []attribute.KeyValue{Notices([]coord.Notice{n})}
	if at.Before(start) {
		attrs = append(attrs, attribute.Float64("urdr.waited", start.Sub(at).Seconds()))
		at = start
	}
	span.AddEvent("urdr.notified", trace.WithTimestamp(at), trace.WithAttributes(attrs...))
}

// Links collects the spans that asked for work done later for them all,
// to link that work's span to them.
type Links struct {
	links []trace.Link
}

// Add adds the span in ctx, if there is one, unless it is the last one
// added or there are enough.
func (l *Links) Add(ctx context.Context) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() || !sc.IsSampled() || len(l.links) == maxLinks {
		return
	}
	if n := len(l.links); n > 0 && l.links[n-1].SpanContext.Equal(sc) {
		return
	}
	l.links = append(l.links, trace.Link{SpanContext: sc})
}

// Take returns the links and forgets them.
func (l *Links) Take() []trace.Link {
	links := l.links
	l.links = nil
	return links
}
