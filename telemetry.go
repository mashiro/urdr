package urdr

import (
	"context"
	"encoding/hex"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

const instrumentation = tracing.Scope

var durationBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type telemetry struct {
	tracer   trace.Tracer
	meter    metric.Meter
	commands metric.Int64Counter
	duration metric.Float64Histogram
	applied  metric.Int64Counter
	failed   metric.Int64Counter
	skipped  metric.Int64Counter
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
	t.commands, _ = meter.Int64Counter("urdr.commands", metric.WithDescription("Commands run, by command and outcome."))
	t.duration, _ = meter.Float64Histogram("urdr.command.duration", metric.WithUnit("s"), metric.WithDescription("How long commands take."),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	t.applied, _ = meter.Int64Counter("urdr.events.applied", metric.WithDescription("Events applied by reactors."))
	t.failed, _ = meter.Int64Counter("urdr.reactions.failed", metric.WithDescription("Reactions that failed and will be retried."))
	t.skipped, _ = meter.Int64Counter("urdr.events.skipped", metric.WithDescription("Events reactors went on after without success, because the handler returned Skip, an operator skipped the event or WithGiveUpAfter ran out."))
	return t
}

type commandTrace struct {
	telemetry *telemetry
	name      string
	started   time.Time
	span      trace.Span
	replayed  bool
	denied    bool
	// missing is set for a lookup that finds no decision.
	missing bool
	// preparing is set for a question about the command's contract.
	preparing bool
	// waited is how long other commands of the process held the stream.
	waited   time.Duration
	stale    bool
	attempts int
	cached   bool
	token    string
	version  uint64
}

func (t *telemetry) startCommand(ctx context.Context, name string, stream store.StreamRef) (context.Context, commandTrace) {
	started := time.Now()
	ctx, span := t.tracer.Start(ctx, "urdr.command "+name, trace.WithAttributes(
		attribute.String("urdr.command", name), streamAttr(stream.String())))
	return ctx, commandTrace{telemetry: t, name: name, started: started, span: span}
}

func (c *commandTrace) outcome(err error) string {
	switch {
	case c.replayed:
		return "replayed"
	case c.missing:
		return "undecided"
	case c.denied && engine.IsDecision(connect.CodeOf(err)):
		return "denied"
	case c.stale:
		return "stale"
	case err == nil && c.preparing:
		return "prepared"
	case err == nil:
		return "accepted"
	case decision.Rejected(err):
		return "rejected"
	case ReasonOf(err) == ReasonOverloaded:
		return "overloaded"
	default:
		return connect.CodeOf(err).String()
	}
}

func (c *commandTrace) recordResult(result string) {
	c.span.SetAttributes(
		attribute.String("urdr.outcome", result),
		attribute.Int64("urdr.version", int64(c.version)),
		attribute.String("urdr.token", c.token),
		attribute.Int("urdr.attempts", c.attempts),
		attribute.Bool("urdr.cached", c.cached),
		attribute.Int64("urdr.queue_us", c.waited.Microseconds()),
	)
}

func (c *commandTrace) end(ctx context.Context, err error) {
	result := c.outcome(err)
	if c.span.IsRecording() {
		c.recordResult(result)
		if err != nil && !c.stale && !engine.IsDecision(connect.CodeOf(err)) {
			fail(c.span, err)
		}
	}
	c.span.End()
	attrs := metric.WithAttributes(attribute.String("urdr.command", c.name), attribute.String("urdr.outcome", result))
	c.telemetry.commands.Add(ctx, 1, attrs)
	c.telemetry.duration.Record(ctx, time.Since(c.started).Seconds(), attrs)
}

// endReaction counts successful events individually and a failed batch once.
func (t telemetry) endReaction(ctx context.Context, span trace.Span, who []attribute.KeyValue, count int64, err error) {
	attrs := metric.WithAttributes(who...)
	if err != nil {
		fail(span, err)
		t.failed.Add(ctx, 1, attrs)
	} else {
		t.applied.Add(ctx, count, attrs)
	}
	span.End()
}

func fail(span trace.Span, err error) {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

func (t telemetry) start(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	return ended(t.tracer.Start(ctx, name, trace.WithAttributes(attrs...)))
}

func (t telemetry) startRoot(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(error)) {
	return ended(t.tracer.Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...)))
}

func ended(ctx context.Context, span trace.Span) (context.Context, func(error)) {
	return ctx, func(err error) {
		if err != nil {
			fail(span, err)
		}
		span.End()
	}
}

func positionAttr(position string) attribute.KeyValue {
	return attribute.String("urdr.position", position)
}

// traceparent formats the W3C traceparent header for the span in ctx using a
// stack buffer (zero map allocations on the command hot path).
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
	flags := [1]byte{byte(sc.TraceFlags())}
	hex.Encode(buf[53:55], flags[:])
	return string(buf[:])
}

func remote(tp string) trace.SpanContext {
	return tracing.Remote(tp)
}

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

func eventAttr(r store.Record) attribute.KeyValue { return attribute.String("urdr.event", r.Case) }

func reactorAttrs(r *Reactor) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("urdr.reactor", r.name)}
}

func followerAttrs(kind, name string) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String("urdr."+kind, name)}
}
