//go:build ownerfake

package main

import (
	"slices"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestOwnerCommitTrace(t *testing.T) {
	g, db := fixture()
	if err := g.register(g.route("a")); err != nil {
		t.Fatal(err)
	}
	db.unknown = "committed"
	rec := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := provider.Tracer("test").Start(t.Context(), "CommitDecision")
	out, err := g.CommitDecision(ctx, decision("a", "once", 0, 1))
	span.End()
	if err != nil || !out.GetReplayed() {
		t.Fatal(out, err)
	}
	var names []string
	for _, e := range rec.Ended()[0].Events() {
		names = append(names, e.Name)
	}
	want := []string{"fdb.attempt", "fdb.reads_done", "fdb.staged", "fdb.attempt", "fdb.replay", "fdb.return"}
	if !slices.Equal(names, want) {
		t.Fatal(names)
	}
}

func TestOwnerBatchTrace(t *testing.T) {
	g, _ := fixture()
	if err := g.register(g.route("a")); err != nil {
		t.Fatal(err)
	}
	g.writes = newBatcher(g, maxBatchWidth)
	defer g.writes.close()
	rec := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, span := provider.Tracer("test").Start(t.Context(), "CommitDecision")
	if _, err := g.CommitDecision(ctx, decision("a", "once", 0, 1)); err != nil {
		t.Fatal(err)
	}
	span.End()
	var names []string
	for _, e := range rec.Ended()[0].Events() {
		names = append(names, e.Name)
	}
	if !slices.Equal(names, []string{"fdb.queued", "fdb.attempt", "fdb.reads_done", "fdb.staged", "fdb.return"}) {
		t.Fatal(names)
	}
}
