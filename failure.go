package urdr

import (
	"context"
	"log/slog"
	"time"

	"github.com/mashiro/urdr/store"
)

// reportEvery is how often a projection or reactor partition failing on
// the same event records it again, and how often a stopped projection
// checks whether it was resumed when nothing announces it.
const reportEvery = time.Minute

// reporter records a projection's or reactor partition's failures in the
// database (store.ReportFailure), for one goroutine: when the event it
// fails on changes or it stops, and otherwise at most once every
// reportEvery, since an error's text often changes with every attempt.
type reporter struct {
	store store.Store
	name  string
	// position and at are the last recorded failure's.
	position uint64
	at       time.Time
}

// report records the failure on the event at the position. It returns the
// failure recorded, or a zero Failure when it recorded none: not due, the
// event already passed, or the database failing (which it logs; the next
// report tries again).
func (r *reporter) report(ctx context.Context, position uint64, err error, stopped bool) store.Failure {
	if !stopped && position == r.position && time.Since(r.at) < reportEvery {
		return store.Failure{}
	}
	f, werr := r.store.ReportFailure(ctx, store.Failure{Name: r.name, Position: position, Error: err.Error(), Stopped: stopped})
	if werr != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: recording a failure failed", "name", r.name, "err", werr)
		}
		return store.Failure{}
	}
	r.position, r.at = position, time.Now()
	return f
}

// passed forgets the last report, once the follower moved on: a failure
// after it is recorded at once.
func (r *reporter) passed() {
	r.position, r.at = 0, time.Time{}
}
