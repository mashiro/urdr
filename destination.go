package urdr

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
)

// Destination limits attempts within one process. Share the same pointer
// across workers, relays and Apps that use the same service.
type Destination struct {
	mu                       sync.Mutex
	parallel, rate           int
	active, limit, successes int
	starts                   []time.Time
	next                     int
	generation               uint64
	backoff                  time.Duration
	resume                   time.Time
}

// NewDestination permits at most parallel simultaneous calls and perSecond
// starts in any second. A batch counts once. An outage reduces concurrency
// to one after a delay. Successful calls restore capacity in stages.
func NewDestination(parallel, perSecond int) *Destination {
	if parallel <= 0 || perSecond <= 0 {
		panic("urdr: destination limits must be positive")
	}
	return &Destination{parallel: parallel, limit: parallel, rate: perSecond}
}

// WithDestination shares a limit for calls to a publisher or handler.
// Only use it for handlers that access the same destination. Report
// destination outages with Unavailable or ResourceExhausted. Return other
// errors for problems with a particular event.
func WithDestination(d *Destination) GroupOption {
	if d == nil || d.parallel <= 0 {
		panic("urdr: WithDestination needs a destination from NewDestination")
	}
	return func(r *reactor) { r.destination = d }
}

// probing reports whether the destination has yet to answer after an outage.
// Only one new attempt is admitted in this state.
func (d *Destination) probing() bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.backoff > 0
}

// wait is only a hint before a pull. No worker waits with a grant.
func (d *Destination) wait(now time.Time) time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.delay(now)
}

func (d *Destination) delay(now time.Time) time.Duration {
	if now.Before(d.resume) {
		return d.resume.Sub(now)
	}
	if d.active >= d.limit {
		return 10 * time.Millisecond
	}
	if len(d.starts) == d.rate {
		return max(0, d.starts[d.next].Add(time.Second).Sub(now))
	}
	return 0
}

func (d *Destination) start(clock func() time.Time) (uint64, time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := clock()
	if wait := d.delay(now); wait > 0 {
		return 0, wait
	}
	d.active++
	if len(d.starts) < d.rate {
		d.starts = append(d.starts, now)
	} else {
		d.starts[d.next] = now
		d.next = (d.next + 1) % d.rate
	}
	return d.generation, 0
}

func (d *Destination) finish(now time.Time, generation uint64, failed bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.active--
	if generation != d.generation {
		return
	}
	if failed {
		d.generation++
		d.successes = 0
		d.limit = 1
		d.backoff = min(10*time.Second, max(250*time.Millisecond, 2*d.backoff))
		d.resume = now.Add(d.backoff)
		return
	}
	d.backoff = 0
	if d.limit < d.parallel {
		d.successes++
		if d.successes >= d.limit {
			d.successes = 0
			d.limit += min(d.limit, d.parallel-d.limit)
		}
	}
}

// otherDestination is the failure of a send to a destination that the handler
// does not send to now. It belongs to the event, and tells nothing about the
// Destination of the group.
type otherDestination struct{ error }

func (e otherDestination) Unwrap() error { return e.error }

var errAtCapacity = errors.New("destination attempt limit reached")

// outage distinguishes an unavailable destination from a failed event.
type outage struct{ error }

func (e outage) Unwrap() error   { return e.error }
func unavailable(err error) bool { return errors.As(err, new(outage)) }

func (d *Destination) attempt(ctx context.Context, call func() error) (err error) {
	if d == nil {
		return call()
	}
	generation, wait := d.start(time.Now)
	if wait > 0 {
		return outage{errAtCapacity}
	}
	defer func() {
		failed, unknown := false, ctx.Err() != nil || errors.As(err, new(otherDestination))
		if err != nil && !unknown {
			code := connect.CodeOf(err)
			failed = code == connect.CodeUnavailable || code == connect.CodeResourceExhausted || code == connect.CodeDeadlineExceeded ||
				errors.Is(err, context.DeadlineExceeded) || errors.As(err, new(net.Error))
			if failed {
				err = outage{err}
			}
		}
		if unknown {
			// Cancellation tells us nothing about the destination either.
			d.mu.Lock()
			d.active--
			d.mu.Unlock()
			return
		}
		d.finish(time.Now(), generation, failed)
	}()
	return call()
}
