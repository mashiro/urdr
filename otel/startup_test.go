package otel

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// clearDestinations unsets every variable Startup looks for.
func clearDestinations(t *testing.T) {
	t.Helper()
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	for _, signal := range []string{"TRACES", "METRICS", "LOGS"} {
		t.Setenv("OTEL_"+signal+"_EXPORTER", "")
		t.Setenv("OTEL_EXPORTER_OTLP_"+signal+"_ENDPOINT", "")
	}
}

func TestStartupSendsOnlySignalsWithADestination(t *testing.T) {
	const url = "http://127.0.0.1:1"
	for _, tc := range []struct {
		name                  string
		env                   map[string]string
		traces, metrics, logs bool
	}{
		{name: "nothing"},
		{name: "every signal", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": url}, traces: true, metrics: true, logs: true},
		{name: "an endpoint for one", env: map[string]string{"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": url}, traces: true},
		{name: "an exporter for one", env: map[string]string{"OTEL_METRICS_EXPORTER": "console"}, metrics: true},
		{name: "none is not a destination", env: map[string]string{"OTEL_TRACES_EXPORTER": "none"}},
		{name: "all but one", env: map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": url, "OTEL_LOGS_EXPORTER": "none"}, traces: true, metrics: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearDestinations(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if got := [3]bool{hasDestination("TRACES"), hasDestination("METRICS"), hasDestination("LOGS")}; got != [3]bool{tc.traces, tc.metrics, tc.logs} {
				t.Errorf("traces, metrics, logs = %v", got)
			}
			tracers, meters := otel.GetTracerProvider(), otel.GetMeterProvider()
			t.Cleanup(func() { otel.SetTracerProvider(tracers); otel.SetMeterProvider(meters) })
			opt, stop, err := Startup("test")(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if started := opt != nil && stop != nil; started != (tc.traces || tc.metrics || tc.logs) {
				t.Fatalf("started = %v", started)
			}
			if stop == nil {
				return
			}
			if _, ok := otel.GetTracerProvider().(*sdktrace.TracerProvider); ok != tc.traces {
				t.Errorf("SDK traces = %v", ok)
			}
			if _, ok := otel.GetMeterProvider().(*sdkmetric.MeterProvider); ok != tc.metrics {
				t.Errorf("SDK metrics = %v", ok)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel() // nothing listens at url
			_ = stop(ctx)
		})
	}
}
