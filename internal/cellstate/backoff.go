package cellstate

import (
	"math/rand/v2"
	"time"
)

const (
	firstBackoff = 100 * time.Millisecond
	// DefaultMaxBackoff applies when a request names no bound.
	DefaultMaxBackoff = 25600 * time.Millisecond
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
