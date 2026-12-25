package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/tests/load/target"
)

func TestLoadTelemetry(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "false")
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(old)
	ctx, parent := provider.Tracer("test").Start(t.Context(), "request")
	defer parent.End()
	db := func() string { return postgrestest.Pool(t).Config().ConnString() }
	events, err := target.Pool(ctx, db(), "events")
	if err != nil {
		t.Fatal(err)
	}
	defer events.Close()
	if err := events.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	reports, err := target.Pool(ctx, db(), "reports")
	if err != nil {
		t.Fatal(err)
	}
	defer reports.Close()
	if _, err := reports.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	missing := map[string]bool{"events": true, "reports": true}
	for _, span := range recorder.Ended() {
		for _, attr := range span.Attributes() {
			if attr.Key == "urdr.load.database" {
				delete(missing, attr.Value.AsString())
			}
		}
	}
	if len(missing) > 0 {
		t.Fatalf("missing database spans: %v", missing)
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	pool, err := target.Pool(ctx, db(), "reports")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if pool.Config().ConnConfig.Tracer != nil {
		t.Fatal("disabled tracing still installed")
	}
}

// TestLoadMetricShutdown cancels serving after the first status export.
// The SDK collects database-backed gauges once more during shutdown.
func TestLoadMetricShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var final atomic.Bool
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		if bytes.Contains(body, []byte("urdr.lag.events")) {
			if ctx.Err() != nil {
				final.Store(true)
			}
			cancel()
		}
	}))
	defer receiver.Close()
	defer otel.SetMeterProvider(otel.GetMeterProvider())
	defer otel.SetTextMapPropagator(otel.GetTextMapPropagator())
	db := func() string { return postgrestest.Pool(t).Config().ConnString() }
	t.Setenv("DATABASE_URL", db())
	t.Setenv("REPORT_URL", db())
	t.Setenv("ADDR", "127.0.0.1:0")
	t.Setenv("OTEL_SDK_DISABLED", "false")
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_LOGS_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "otlp")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "http/protobuf")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", receiver.URL+"/v1/metrics")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", "none")
	t.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "500")
	if err := run(ctx); err != nil {
		t.Fatalf("shutdown: %+v", err)
	}
	if !final.Load() {
		t.Fatal("missing final reactor status metrics")
	}
}
