package target

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
)

// StartTelemetry sets up the global OpenTelemetry providers and slog as the
// OTEL_* variables say, over OTLP by default, and returns the function that
// flushes and stops them. OTEL_SERVICE_NAME overrides the service's name.
func StartTelemetry(ctx context.Context, service string) (_ func(context.Context) error, err error) {
	var stops []func(context.Context) error
	stop := func(ctx context.Context) error {
		var err error
		for _, stop := range slices.Backward(stops) {
			err = errors.Join(err, stop(ctx))
		}
		return err
	}
	if !telemetryEnabled() {
		return stop, nil
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, stop(ctx))
		}
	}()
	res, err := resource.New(ctx, resource.WithTelemetrySDK(), resource.WithAttributes(semconv.ServiceName(service)), resource.WithFromEnv())
	if err != nil {
		return nil, err
	}
	spans, err := autoexport.NewSpanExporter(ctx)
	if err != nil {
		return nil, err
	}
	if !autoexport.IsNoneSpanExporter(spans) {
		tp := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(spans))
		otel.SetTracerProvider(tp)
		stops = append(stops, tp.Shutdown)
	}
	metrics, err := autoexport.NewMetricReader(ctx)
	if err != nil {
		return nil, err
	}
	if !autoexport.IsNoneMetricReader(metrics) {
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res), sdkmetric.WithReader(metrics))
		otel.SetMeterProvider(mp)
		stops = append(stops, mp.Shutdown)
	}
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	logs, err := autoexport.NewLogExporter(ctx)
	if err != nil {
		return nil, err
	}
	if !autoexport.IsNoneLogExporter(logs) {
		lp := sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(logs)))
		slog.SetDefault(slog.New(slog.NewMultiHandler(slog.NewTextHandler(os.Stderr, nil), otelslog.NewHandler("log/slog", otelslog.WithLoggerProvider(lp)))))
		stops = append(stops, lp.Shutdown)
	}
	return stop, nil
}
