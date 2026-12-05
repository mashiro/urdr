package tracing

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace/noop"
)

// Without an SDK a round's span costs what the tracer's no-op does: the
// name and the options are made once for the follower.
func TestAFollowersSpanCostsNoMoreThanTheTracerWithoutAnSDK(t *testing.T) {
	tr := &Tracer{}
	tr.Use(noop.NewTracerProvider())
	ctx := context.Background()
	bare := testing.AllocsPerRun(100, func() {
		_, span := tr.Start(ctx, "urdr.advance ledger")
		span.End()
	})
	for _, kind := range []Kind{KindProjection, KindReactor} {
		round := testing.AllocsPerRun(100, func() {
			_, r := Advance(ctx, tr, kind, "mailer#1/4", time.Time{})
			r.Read(nil, false)
			r.End(nil)
		})
		if round > bare {
			t.Errorf("a round's span allocates %v times, the tracer alone %v", round, bare)
		}
	}
	named := testing.AllocsPerRun(100, func() {
		name, opts := Named("urdr.await", KindProjection, "ledger", false)
		_, span := tr.Start(ctx, name, opts...)
		End(span, nil)
	})
	if named > bare {
		t.Errorf("a named span allocates %v times, the tracer alone %v", named, bare)
	}
}

func TestNamedNamesTheFollower(t *testing.T) {
	name, opts := Named("urdr.backoff", KindReactor, "mailer#1/4", true)
	if name != "urdr.backoff mailer#1/4" || len(opts) != 2 {
		t.Errorf("Named = %q with %d options, want the name, the attributes and a new root", name, len(opts))
	}
	again, same := Named("urdr.backoff", KindReactor, "mailer#1/4", true)
	if again != name || &same[0] != &opts[0] {
		t.Error("Named made the same span's start twice")
	}
	if _, child := Named("urdr.backoff", KindReactor, "mailer#1/4", false); len(child) != 1 {
		t.Errorf("a span that is not a root has %d options, want the attributes", len(child))
	}
}
