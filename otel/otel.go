// Package otel is urdr's OpenTelemetry extension. With it, an App sets
// up the OpenTelemetry SDK when it starts serving, as the standard OTEL_*
// environment variables say, traces and measures each RPC, and sends what
// is logged through slog:
//
//	app := urdr.New(store, urdr.WithExtensions(otel.New(otel.WithServiceName("cart"))))
//
// See docs/API.md §9.
package otel

import (
	"cmp"
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/otelconnect"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr"
)

// Option configures the extension.
type Option func(*config)

type config struct {
	serviceName    string
	tracerProvider trace.TracerProvider
	meterProvider  metric.MeterProvider
	loggerProvider otellog.LoggerProvider
	noSDKSetup     bool
	noRPCs         bool
	// needDestination leaves out the signals the environment names no
	// destination for (Startup).
	needDestination bool
	rpcOptions      []otelconnect.Option
}

// WithServiceName names the service (service.name) in the telemetry the
// extension sets up. OTEL_SERVICE_NAME and OTEL_RESOURCE_ATTRIBUTES
// override it; without either, the name is "unknown_service:" and the
// executable's name.
func WithServiceName(name string) Option {
	return func(c *config) { c.serviceName = name }
}

// WithTracerProvider sends urdr's spans and the RPCs' to tp, and sets up
// no traces.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(c *config) { c.tracerProvider = tp }
}

// WithMeterProvider sends urdr's metrics and the RPCs' to mp, and sets up
// no metrics.
func WithMeterProvider(mp metric.MeterProvider) Option {
	return func(c *config) { c.meterProvider = mp }
}

// WithLoggerProvider sends what is logged through slog to lp, and sets up
// no logs.
func WithLoggerProvider(lp otellog.LoggerProvider) Option {
	return func(c *config) { c.loggerProvider = lp }
}

// WithoutSDKSetup sets up no part of the SDK, for an application that sets
// it up itself: urdr and the RPCs report through the global providers as
// the application sets them, or the ones the other options give.
func WithoutSDKSetup() Option {
	return func(c *config) { c.noSDKSetup = true }
}

// WithoutRPCs stops tracing and measuring each RPC.
func WithoutRPCs() Option {
	return func(c *config) { c.noRPCs = true }
}

// WithRPCOptions traces and measures the RPCs with otelconnect's options
// (otelconnect.WithTrustRemote, say), after the providers the extension
// gives it.
func WithRPCOptions(opts ...otelconnect.Option) Option {
	return func(c *config) { c.rpcOptions = append(c.rpcOptions, opts...) }
}

// New returns the extension. It panics if otelconnect rejects the
// WithRPCOptions.
//
// When the App starts its extensions (in Serve, or StartExtensions), the
// extension sets up traces, metrics and logs as the OTEL_* variables say:
// over OTLP to OTEL_EXPORTER_OTLP_ENDPOINT by default;
// OTEL_TRACES_EXPORTER=none and the like turn a signal off, and
// OTEL_SDK_DISABLED=true all of them. The tracer and meter providers become
// the global ones, with the W3C trace context and baggage as the
// propagator, for other instrumentation (otelpgx, say) to use too. Records
// logged through slog are then sent as well as written where they were
// before (standard error by default), and carry the trace they belong to.
// When the extensions stop, it flushes what is buffered, stops the SDK and
// restores slog's default.
//
// Each RPC is traced and measured with otelconnect, outside the
// application's interceptors.
func New(opts ...Option) urdr.Extension {
	var c config
	for _, opt := range opts {
		opt(&c)
	}
	var rpcs connect.ServerInterceptor
	if !c.noRPCs {
		rpcs = c.rpcInterceptor()
	}
	return func(x *urdr.Extender) {
		if c.tracerProvider != nil {
			x.TracerProvider(c.tracerProvider)
		}
		if c.meterProvider != nil {
			x.MeterProvider(c.meterProvider)
		}
		if rpcs != nil {
			x.Interceptors(rpcs)
		}
		x.OnStart(c.start)
	}
}

// Start sets up traces, metrics and logs as New's extension does when an
// App starts it, for a process that has no App: a gateway that only routes
// requests, a command-line tool. It returns the function that flushes and
// stops the SDK. The options about RPCs do not apply; trace the process's
// own handlers and clients with otelconnect or otelhttp, which use the
// global providers Start sets.
func Start(ctx context.Context, opts ...Option) (stop func(context.Context) error, err error) {
	var c config
	for _, opt := range opts {
		opt(&c)
	}
	return c.start(ctx)
}

func (c *config) rpcInterceptor() connect.ServerInterceptor {
	var opts []otelconnect.Option
	if c.tracerProvider != nil {
		opts = append(opts, otelconnect.WithTracerProvider(c.tracerProvider))
	}
	if c.meterProvider != nil {
		opts = append(opts, otelconnect.WithMeterProvider(c.meterProvider))
	}
	interceptor, err := otelconnect.NewServerInterceptor(append(opts, c.rpcOptions...)...)
	if err != nil {
		panic("otel: otelconnect: " + err.Error())
	}
	return interceptor
}

// start sets up the SDK and returns a function stopping it.
func (c *config) start(ctx context.Context) (stop func(context.Context) error, err error) {
	var stops []func(context.Context) error
	stopAll := func(ctx context.Context) error {
		var err error
		for i := len(stops) - 1; i >= 0; i-- {
			err = errors.Join(err, stops[i](ctx))
		}
		return err
	}
	if c.noSDKSetup || strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true") {
		return stopAll, nil
	}
	defer func() {
		if err != nil {
			_ = stopAll(ctx)
		}
	}()
	res, err := c.resource(ctx)
	if err != nil {
		return nil, err
	}
	if c.tracerProvider == nil && c.sends("TRACES") {
		spans, err := autoexport.NewSpanExporter(ctx)
		if err != nil {
			return nil, err
		}
		if !autoexport.IsNoneSpanExporter(spans) {
			tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(spans))
			otel.SetTracerProvider(tp)
			stops = append(stops, tp.Shutdown)
		}
	}
	if c.meterProvider == nil && c.sends("METRICS") {
		metrics, err := autoexport.NewMetricReader(ctx)
		if err != nil {
			return nil, err
		}
		if !autoexport.IsNoneMetricReader(metrics) {
			mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(metrics))
			otel.SetMeterProvider(mp)
			stops = append(stops, mp.Shutdown)
		}
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	lp := c.loggerProvider
	if lp == nil && c.sends("LOGS") {
		logs, err := autoexport.NewLogExporter(ctx)
		if err != nil {
			return nil, err
		}
		if !autoexport.IsNoneLogExporter(logs) {
			sdk := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(logs)))
			lp = sdk
			stops = append(stops, sdk.Shutdown)
		}
	}
	if lp != nil {
		stops = append(stops, bridgeSlog(lp))
	}
	return stopAll, nil
}

// resource describes the service. Later sources win, so the OTEL_*
// variables override WithServiceName.
func (c *config) resource(ctx context.Context) (*resource.Resource, error) {
	name := cmp.Or(c.serviceName, "unknown_service:"+filepath.Base(os.Args[0]))
	return resource.New(ctx,
		resource.WithTelemetrySDK(),
		resource.WithAttributes(semconv.ServiceName(name)),
		resource.WithFromEnv(),
	)
}

// builtinHandler is slog's own default handler, which writes through the
// log package; a handler wrapping it cannot become the default, since the
// log package then writes through the default.
var builtinHandler = slog.Default().Handler()

// bridgeSlog makes slog's default send its records to lp as well as to the
// handler it had, and returns a function restoring it.
func bridgeSlog(lp otellog.LoggerProvider) func(context.Context) error {
	previous, out, flags := slog.Default(), log.Writer(), log.Flags()
	console := previous.Handler()
	if console == builtinHandler {
		console = slog.NewTextHandler(os.Stderr, nil)
	}
	slog.SetDefault(slog.New(slog.NewMultiHandler(console, otelslog.NewHandler("log/slog", otelslog.WithLoggerProvider(lp)))))
	return func(context.Context) error {
		slog.SetDefault(previous)
		log.SetOutput(out)
		log.SetFlags(flags)
		return nil
	}
}
