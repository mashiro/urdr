package urdr

import (
	"context"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/internal/engine"
)

// instrumentation is the name urdr's tracer and meter carry.
const instrumentation = "github.com/mashiro/urdr"

// WithTracerProvider sets where urdr's spans go (the global provider by
// default).
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(a *App) { a.tracerProvider = tp }
}

// WithMeterProvider sets where urdr's metrics go (the global provider by
// default).
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(a *App) { a.meterProvider = mp }
}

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
	t.duration, _ = meter.Float64Histogram("urdr.command.duration", metric.WithUnit("s"), metric.WithDescription("How long commands take."))
	t.applied, _ = meter.Int64Counter("urdr.events.applied", metric.WithDescription("Events applied by background projections and reactors."))
	t.failed, _ = meter.Int64Counter("urdr.reactions.failed", metric.WithDescription("Reactions that failed and will be retried."))
	return t
}

// outcome names what a command's error means: accepted, rejected, or the
// failure's code. A command returning its recorded outcome is "replayed"
// instead.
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

// traceparent returns the W3C traceparent of the span in ctx, or empty.
func traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// remote returns the span a stored traceparent names.
func remote(tp string) trace.SpanContext {
	if tp == "" {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": tp})
	return trace.SpanContextFromContext(ctx)
}

// continuing returns ctx with the stored traceparent's span as its parent,
// so work an event or a schedule causes joins the trace that caused it.
func continuing(ctx context.Context, tp string) context.Context {
	if sc := remote(tp); sc.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, sc)
	}
	return ctx
}

func streamAttr(stream string) attribute.KeyValue { return attribute.String("urdr.stream", stream) }
