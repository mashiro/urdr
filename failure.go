package urdr

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr/store"
)

// reportEvery is how often a projection or reactor partition failing on
// the same event records it again, and how often a stopped projection
// checks whether it was resumed when nothing announces it.
const reportEvery = time.Minute

// restartAfter is how long a projection waits before it goes on when the
// database refused to record its stop, because another process passed the
// event or reset the projection meanwhile.
const restartAfter = time.Second

// reporter records a projection's or reactor partition's failures in the
// database (store.ReportFailure), for one goroutine: when the event it
// fails on changes or it stops, and otherwise at most once every
// reportEvery, since an error's text often changes with every attempt.
type reporter struct {
	store     store.Store
	telemetry telemetry
	name      string
	// reactor is the reactor the partition is of; empty for a projection.
	reactor string
	// who names the projection or reactor partition in the spans.
	who []attribute.KeyValue
	// position and at are the last recorded failure's.
	position uint64
	at       time.Time
}

// report records the failure on the event at the position. It returns the
// failure recorded (a zero Failure when the database recorded none, see
// store.ReportFailure), whether the database recorded none because the
// reactor is paused, and false when it did not write it: not due, or the
// database failing (which it logs; the next report tries again).
func (r *reporter) report(ctx context.Context, position uint64, err error, stopped bool) (f store.Failure, paused, ok bool) {
	if !stopped && position == r.position && time.Since(r.at) < reportEvery {
		return store.Failure{}, false, false
	}
	ctx, end := r.telemetry.startRoot(ctx, "urdr.report "+r.name, append(slices.Clone(r.who), positionAttr(position), attribute.Bool("urdr.stopped", stopped))...)
	f, paused, werr := r.store.ReportFailure(ctx, r.reactor, store.Failure{Name: r.name, Position: position, Error: err.Error(), Stopped: stopped})
	end(werr)
	if werr != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: recording a failure failed", "name", r.name, "err", werr)
		}
		return store.Failure{}, false, false
	}
	if paused {
		// Nothing is recorded: the first failure after the resume is.
		r.passed()
		return store.Failure{}, true, true
	}
	r.position, r.at = position, time.Now()
	return f, false, true
}

// passed forgets the last report, once the follower moved on: a failure
// after it is recorded at once.
func (r *reporter) passed() {
	r.position, r.at = 0, time.Time{}
}
