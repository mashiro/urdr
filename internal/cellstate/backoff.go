package cellstate

import (
	"math/rand/v2"
	"time"
)

const (
	firstBackoff = 100 * time.Millisecond
	// DefaultMaxBackoff applies when a request names no bound.
	DefaultMaxBackoff = 30 * time.Second
	// maxWait bounds the time between two checks of an event that waits for a
	// View. Nobody reports that the View has gone on.
	maxWait = 2 * time.Second
	// elsewherePause is the time before every worker tries an event again that waits for
	// one which knows an event of another stream. A deletion of that stream ends the wait,
	// and nobody reports it.
	elsewherePause = 30 * time.Second
)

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
