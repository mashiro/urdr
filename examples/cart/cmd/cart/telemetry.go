package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"connectrpc.com/otelconnect"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/mashiro/urdr"
)

// telemetry sends traces, metrics and logs to the OpenTelemetry collector at
// OTEL_EXPORTER_OTLP_ENDPOINT, and nothing without it or with
// OTEL_SDK_DISABLED=true. The SDK reads the other OTEL_* variables.
func telemetry(ctx context.Context) (urdr.Option, func(context.Context) error, error) {
	// The SDK for Go does not read OTEL_SDK_DISABLED.
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" || strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true") {
		return nil, nil, nil
	}
	const name = "urdr-example-cart"
	res, err := resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(semconv.ServiceName(name)), resource.WithFromEnv())
	if err != nil {
		return nil, nil, err
	}
	spans, traceErr := autoexport.NewSpanExporter(ctx)
	metrics, metricErr := autoexport.NewMetricReader(ctx)
	records, logErr := autoexport.NewLogExporter(ctx)
	if err := errors.Join(traceErr, metricErr, logErr); err != nil {
		return nil, nil, err
	}
	traces := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(spans))
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(metrics))
	logs := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(records)))
	stop := func(ctx context.Context) error {
		return errors.Join(traces.Shutdown(ctx), meters.Shutdown(ctx), logs.Shutdown(ctx))
	}
	// urdr and otelconnect use the global providers.
	otel.SetTracerProvider(traces)
	otel.SetMeterProvider(meters)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	slog.SetDefault(slog.New(slog.NewMultiHandler(
		slog.NewTextHandler(os.Stderr, nil), otelslog.NewHandler(name, otelslog.WithLoggerProvider(logs)))))
	rpcs, err := otelconnect.NewServerInterceptor()
	if err != nil {
		return nil, nil, errors.Join(err, stop(ctx))
	}
	return urdr.WithExtensions(func(x *urdr.Extender) { x.Interceptors(rpcs) }), stop, nil
}
