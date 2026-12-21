//go:build fdb

package foundationdb

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// timing is when the steps of one storage transaction happened. A
// retried transaction keeps the steps of its last attempt and counts
// the attempts.
type timing struct {
	start, issued, read, staged, returned time.Time
	attempts                              int
	hinted, split                         bool
}

// begin starts an attempt.
func (t *timing) begin() {
	*t = timing{start: time.Now(), attempts: t.attempts + 1}
}

func micros(from, to time.Time) int64 {
	if from.IsZero() || to.IsZero() {
		return 0
	}
	return to.Sub(from).Microseconds()
}

// commit names the steps of a transaction that reads a stream's head,
// stages a decision and commits: sending the reads, waiting for them,
// staging the writes, and waiting for the commit.
func (t timing) commit() []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.Int("urdr.fdb.tx.attempts", t.attempts),
		attribute.Int64("urdr.fdb.tx.issue_us", micros(t.start, t.issued)),
		attribute.Int64("urdr.fdb.tx.read_us", micros(t.issued, t.read)),
		attribute.Int64("urdr.fdb.tx.stage_us", micros(t.read, t.staged)),
		attribute.Int64("urdr.fdb.tx.commit_us", micros(t.staged, t.returned)),
	}
	if t.hinted {
		attrs = append(attrs, attribute.Bool("urdr.fdb.tx.hinted", true))
	}
	if t.split {
		attrs = append(attrs, attribute.Bool("urdr.fdb.tx.split", true))
	}
	return attrs
}

// lookup names the steps of a read of a recorded outcome and, on a
// miss, of the stream's head.
func (t timing) lookup() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Int("urdr.fdb.lookup.attempts", t.attempts),
		attribute.Int64("urdr.fdb.lookup.issue_us", micros(t.start, t.issued)),
		attribute.Int64("urdr.fdb.lookup.outcome_us", micros(t.issued, t.read)),
		attribute.Int64("urdr.fdb.lookup.head_us", micros(t.read, t.staged)),
	}
}

type timingKey struct{}

// withTiming asks the transaction run in ctx to leave its timing in t
// instead of on ctx's span: a packet's transaction serves several
// callers, each with a span of its own. A nil t asks for no timing.
func withTiming(ctx context.Context, t *timing) context.Context {
	return context.WithValue(ctx, timingKey{}, t)
}

// keep gives a transaction's timing to whoever asked for it, or else to
// the recording span in ctx.
func (t timing) keep(ctx context.Context, attrs func(timing) []attribute.KeyValue) {
	if holder, asked := ctx.Value(timingKey{}).(*timing); asked {
		if holder != nil {
			*holder = t
		}
		return
	}
	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(attrs(t)...)
	}
}
