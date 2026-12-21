package foundationdb

import (
	"strconv"
	"sync"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func spanAttrs(t *testing.T, rec *tracetest.SpanRecorder, name string) []map[attribute.Key]attribute.Value {
	t.Helper()
	var rows []map[attribute.Key]attribute.Value
	for _, s := range rec.Ended() {
		if s.Name() != name {
			continue
		}
		row := map[attribute.Key]attribute.Value{}
		for _, kv := range s.Attributes() {
			row[kv.Key] = kv.Value
		}
		rows = append(rows, row)
	}
	return rows
}

// TestTiming checks that a caller's recording span says where one
// decision spent its time, alone and in a shared transaction.
func TestTiming(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openCart("/tmp/4500.cluster", "timing", "timing")
	if err != nil {
		t.Fatal(err)
	}
	rec := tracetest.NewSpanRecorder()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)).Tracer("test")
	steps := []attribute.Key{"urdr.fdb.tx.issue_us", "urdr.fdb.tx.read_us", "urdr.fdb.tx.stage_us", "urdr.fdb.tx.commit_us"}

	ctx, span := tracer.Start(t.Context(), "direct")
	if _, err = g.CommitDecision(ctx, decision("direct", "key", 0, 1)); err != nil {
		t.Fatal(err)
	}
	span.End()
	rows := spanAttrs(t, rec, "direct")
	if len(rows) != 1 || rows[0]["urdr.fdb.tx.attempts"].AsInt64() != 1 || rows[0]["urdr.fdb.tx.commit_us"].AsInt64() <= 0 {
		t.Fatal(rows)
	}
	for _, k := range steps {
		if _, ok := rows[0][k]; !ok {
			t.Fatal("missing", k)
		}
	}
	if _, ok := rows[0]["urdr.fdb.packet"]; ok {
		t.Fatal("a direct decision waits in no packet")
	}

	c := g.client()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			ctx, span := tracer.Start(t.Context(), "packed")
			defer span.End()
			if _, e := c.CommitDecision(ctx, decision("packed-"+strconv.Itoa(i), "key", 0, 1)); e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	rows = spanAttrs(t, rec, "packed")
	if len(rows) != 8 {
		t.Fatal(len(rows))
	}
	shared := 0
	for _, row := range rows {
		n := row["urdr.fdb.packet"].AsInt64()
		if n < 1 || n > 8 || row["urdr.fdb.queue_us"].AsInt64() < 0 || row["urdr.fdb.tx.attempts"].AsInt64() < 1 || row["urdr.fdb.tx.commit_us"].AsInt64() <= 0 {
			t.Fatal(row)
		}
		if n > 1 {
			shared++
		}
	}
	if shared == 0 {
		t.Fatal("no decision shared a transaction")
	}

	ctx, span = tracer.Start(t.Context(), "lookup")
	req := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: "direct", CommandId: "other", Command: "command", HistoryAfterVersion: proto64(0)}.Build()
	if _, err = g.LookupDecision(ctx, req); err != nil {
		t.Fatal(err)
	}
	span.End()
	rows = spanAttrs(t, rec, "lookup")
	if len(rows) != 1 || rows[0]["urdr.fdb.lookup.attempts"].AsInt64() != 1 {
		t.Fatal(rows)
	}
	for _, k := range []attribute.Key{"urdr.fdb.lookup.issue_us", "urdr.fdb.lookup.outcome_us", "urdr.fdb.lookup.head_us"} {
		if _, ok := rows[0][k]; !ok {
			t.Fatal("missing", k)
		}
	}

	// Without a recording span nothing is kept for the caller.
	if _, err = c.CommitDecision(t.Context(), decision("quiet", "key", 0, 1)); err != nil {
		t.Fatal(err)
	}
}

func proto64(n uint64) *uint64 { return &n }
