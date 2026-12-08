package urdr

import (
	"context"
	"encoding/hex"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// instrumentation is the name urdr's tracer and meter carry.
const instrumentation = tracing.Scope

// durationBuckets are the bucket boundaries of urdr.command.duration, in
// seconds: the SDK's default ones suit milliseconds, and would put every
// command in the first bucket.
var durationBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// telemetry is urdr's tracer and instruments.
type telemetry struct {
	tracer trace.Tracer
	meter  metric.Meter
	// commands counts commands by command and outcome; duration measures
	// them in seconds.
	commands metric.Int64Counter
	duration metric.Float64Histogram
	// applied counts events applied by background projections and
	// reactors, by name; failed counts failing reactions, by reactor.
	applied metric.Int64Counter
	failed  metric.Int64Counter
}

func newTelemetry(tp trace.TracerProvider, mp metric.MeterProvider) telemetry {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter(instrumentation)
	t := telemetry{tracer: tp.Tracer(instrumentation), meter: meter}
	// Instrument creation fails only on invalid names; the ones here are
	// fixed and valid, and a failed instrument is a working no-op.
	t.commands, _ = meter.Int64Counter("urdr.commands", metric.WithDescription("Commands run, by command and outcome."))
	t.duration, _ = meter.Float64Histogram("urdr.command.duration", metric.WithUnit("s"), metric.WithDescription("How long commands take."),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	t.applied, _ = meter.Int64Counter("urdr.events.applied", metric.WithDescription("Events applied by background projections and reactors."))
	t.failed, _ = meter.Int64Counter("urdr.reactions.failed", metric.WithDescription("Reactions that failed and will be retried."))
	return t
}

// outcome names what a command's error means: accepted, rejected, or the
// failure's code. A command returning its recorded outcome is "replayed"
// instead, one its authorization check denies is "denied", and one refused
// for a stream not at the version it expects is "stale".
func outcome(err error) string {
	switch {
	case err == nil:
		return "accepted"
	case engine.IsDecision(connect.CodeOf(err)):
		return "rejected"
	default:
		return connect.CodeOf(err).String()
	}
}

// fail marks a span as failed.
func fail(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// start starts the span of work urdr does besides running a command or
// handling an event (migrating, rebuilding, running a request, recording
// a failure), which is then the parent of the statements the work runs.
// The function it returns ends the span, failed when the work's error is
// not nil.
func (t telemetry) start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	return ended(t.tracer.Start(ctx, name, trace.WithAttributes(attrs...)))
}

// startRoot is start for work that Run does by itself: its span is a
// trace of its own, whatever span Run was called in, which lasts as long
// as the process.
func (t telemetry) startRoot(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	return ended(t.tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...)))
}

// ended returns the span's context and what ends it, for start.
func ended(ctx context.Context, span trace.Span) (context.Context, func(error)) {
	return ctx, func(err error) {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}
}

// positionAttr is an event's position.
func positionAttr(position uint64) attribute.KeyValue {
	return attribute.Int64("urdr.position", int64(position))
}

// traceparent returns the W3C traceparent of the span in ctx, or empty.
func traceparent(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	var buf [55]byte
	buf[0], buf[1], buf[2] = '0', '0', '-'
	tid := sc.TraceID()
	hex.Encode(buf[3:35], tid[:])
	buf[35] = '-'
	sid := sc.SpanID()
	hex.Encode(buf[36:52], sid[:])
	buf[52] = '-'
	var flags [1]byte
	flags[0] = byte(sc.TraceFlags())
	hex.Encode(buf[53:55], flags[:])
	return string(buf[:])
}

// remote returns the span a stored traceparent names.
func remote(tp string) trace.SpanContext {
	return tracing.Remote(tp)
}

// continuing returns ctx with the stored traceparent's span as its parent,
// so work an event or a schedule causes joins the trace that caused it,
// and a link to the span ctx had: the round that does the work (a
// projection's or reactor's "urdr.advance", the scheduled commands'
// "urdr.schedule"), or the request that retries it. Without a stored
// traceparent the work stays that span's child, and there is no link.
func continuing(ctx context.Context, tp string) (context.Context, []trace.Link) {
	sc := remote(tp)
	if !sc.IsValid() {
		return ctx, nil
	}
	var links []trace.Link
	if in := trace.SpanContextFromContext(ctx); in.IsValid() {
		links = []trace.Link{{SpanContext: in}}
	}
	return trace.ContextWithRemoteSpanContext(ctx, sc), links
}

func streamAttr(stream string) attribute.KeyValue { return attribute.String("urdr.stream", stream) }

// eventAttr names the event union's case an event was stored as, e.g.
// "item_added".
func eventAttr(r store.Record) attribute.KeyValue { return attribute.String("urdr.event", r.Case) }

// reactorAttrs name a reactor, and its partition when it runs in more
// than one.
func reactorAttrs(r *Reactor, partition int) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("urdr.reactor", r.name)}
	if r.partitions > 1 {
		attrs = append(attrs, attribute.Int("urdr.partition", partition))
	}
	return attrs
}

// followerAttrs name a background projection or a reactor, from the name
// it records its position under (a reactor partition's is
// "<reactor>#<i>/<n>").
func followerAttrs(kind, name string) []attribute.KeyValue {
	if kind == "reactor" {
		return tracing.Reactor(name)
	}
	return []attribute.KeyValue{attribute.String("urdr."+kind, name)}
}
