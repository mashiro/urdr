package cellstate

import (
	"math/rand/v2"
	"time"
)

const (
	firstBackoff = 100 * time.Millisecond
	// DefaultMaxBackoff applies when a request names no bound.
	DefaultMaxBackoff = 30 * time.Second
	// maxWait bounds the time between two checks of an event that waits for something
	// that the Cell cannot tell. Nobody reports that it can go on.
	maxWait = 2 * time.Second
	// elsewherePause is the time before every worker tries an event again that waits for
	// one which knows an event of another stream. A deletion of that stream ends the wait,
	// and nobody reports it.
	elsewherePause = 30 * time.Second
	// elsewhereSpace is the time that each such event of a lane takes. The more wait for
	// the same reason, the later each of them comes again, so they never fill the time of
	// the workers. One that can be handled brings the others at once
	// (PullDeliveryRequest.knows).
	elsewhereSpace = 125 * time.Millisecond
)

// elsewhereBackoff is the time before the next try of an event that waits for one of
// another stream, when this many wait for it on the lane.
func elsewhereBackoff(waiting int) time.Duration {
	return max(elsewherePause, time.Duration(waiting)*elsewhereSpace)
}

// Backoff is the wait before the next retry after this many failures in a row.
// It doubles from 100 ms up to limit. Up to a fifth more, at random, keeps
// streams that failed together from being retried together.
func Backoff(failures int, limit time.Duration) time.Duration {
	if limit <= 0 {
		limit = DefaultMaxBackoff
	}
	d := min(firstBackoff, limit)
	for ; failures > 1 && d < limit; failures-- {
		d = min(2*d, limit)
	}
	return d + rand.N(d/5+1)
}

// waitBackoff is the time before the next check of an event that waits.
func waitBackoff(checks int) time.Duration { return Backoff(checks, maxWait*5/6) }
