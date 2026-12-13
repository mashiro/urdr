package main

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

func TestLoadCluster(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := func() string { return postgrestest.Pool(t).Config().ConnString() }
	directory := db()
	members := []string{db(), db()}
	for range 2 {
		cluster, closeAll, err := openLoadCluster(ctx, directory, members)
		if err != nil {
			t.Fatal(err)
		}
		defer closeAll()
		if err := cluster.WaitRebalanced(ctx); err != nil {
			t.Fatal(err)
		}
		if sources, _ := cluster.Sources(); len(sources) != len(members) {
			t.Fatalf("got %d event stores", len(sources))
		}
	}
}

func TestClusterTelemetry(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "false")
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	defer otel.SetTracerProvider(old)
	ctx, parent := provider.Tracer("test").Start(t.Context(), "request")
	defer parent.End()
	db := func() string { return postgrestest.Pool(t).Config().ConnString() }
	_, closeAll, err := openLoadCluster(ctx, db(), []string{db()})
	if err != nil {
		t.Fatal(err)
	}
	defer closeAll()
	reports, err := loadPool(ctx, db(), "reports")
	if err != nil {
		t.Fatal(err)
	}
	defer reports.Close()
	if _, err := reports.Exec(ctx, "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	missing := map[string]bool{"directory": true, "event-0000": true, "reports": true}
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
	pool, err := loadPool(ctx, db(), "reports")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if pool.Config().ConnConfig.Tracer != nil {
		t.Fatal("disabled tracing still installed")
	}
}
