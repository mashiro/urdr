// Package relay is what the adapters share for a store.Signal and
// store.Leases given to them: publishing notices off the goroutine that
// committed, listening for as long as the Signal can, and falling back to
// the database's locks while the Leases fail.
package relay

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/store"
)

// publishTimeout bounds one Publish.
const publishTimeout = 10 * time.Second

// Sender publishes notices to a Signal soon, off the caller's goroutine:
// the notices sent while one Publish runs go together in the next, each
// kind once. A Publish that fails loses its notices, which the listeners
// make up for the next time they look at the database.
type Sender struct {
	Signal store.Signal

	mu      sync.Mutex
	unsent  []store.Notice
	sending bool
}

// Send publishes the notices soon.
func (s *Sender) Send(ns ...store.Notice) {
	if len(ns) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, n := range ns {
		if !slices.Contains(s.unsent, n) {
			s.unsent = append(s.unsent, n)
		}
	}
	if !s.sending {
		s.sending = true
		go s.send()
	}
}

// send publishes what is unsent until nothing is.
func (s *Sender) send() {
	for {
		s.mu.Lock()
		ns := s.unsent
		s.unsent = nil
		if len(ns) == 0 {
			s.sending = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
		err := s.Signal.Publish(ctx, ns...)
		cancel()
		if err != nil {
			slog.Debug("urdr: announcing changes failed", "err", err)
		}
	}
}

// Inbox holds the notices that arrived for a Listen call until it takes
// them: repeats of a notice not yet taken are one notice.
type Inbox struct {
	// Arrived holds a value when there may be notices to take.
	Arrived chan struct{}

	mu      sync.Mutex
	pending []store.Notice
}

// NewInbox returns an empty Inbox.
func NewInbox() *Inbox {
	return &Inbox{Arrived: make(chan struct{}, 1)}
}

// Add puts a notice in the inbox; it never blocks.
func (b *Inbox) Add(n store.Notice) {
	b.mu.Lock()
	if !slices.Contains(b.pending, n) {
		b.pending = append(b.pending, n)
	}
	b.mu.Unlock()
	select {
	case b.Arrived <- struct{}{}:
	default: // already told
	}
}

// Take empties the inbox and returns what it held, in the order it
// arrived.
func (b *Inbox) Take() []store.Notice {
	b.mu.Lock()
	defer b.mu.Unlock()
	pending := b.pending
	b.pending = nil
	return pending
}

// listenRetry is how long after a Signal's Listen failed it is called
// again.
const listenRetry = time.Second

// Listen passes what the Signal's Listen announces to notify until ctx
// ends, calling it again a while after each time it fails: the caller
// goes on looking at the database meanwhile, so a Signal that is down
// only makes it learn of changes later.
func Listen(ctx context.Context, sig store.Signal, notify func(store.Notice)) {
	failing := false
	for {
		err := sig.Listen(ctx, func(n store.Notice) {
			if n == store.NoticeListening && failing {
				failing = false
				slog.InfoContext(ctx, "urdr: the signal is listening again")
			}
			notify(n)
		})
		if ctx.Err() != nil {
			return
		}
		// Once for an outage, not once for each attempt.
		if !failing {
			failing = true
			slog.WarnContext(ctx, "urdr: the signal stopped listening; changes are found by polling until it does again", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(listenRetry):
		}
	}
}

// leasesRetry is how long after the Leases failed they are asked again.
const leasesRetry = 5 * time.Second

// Leaser asks Leases for leases and, for leasesRetry after they failed,
// reports that there are none to be had, so that the caller uses its
// database's locks meanwhile rather than wait for an answer each time.
type Leaser struct {
	Leases store.Leases

	// downUntil is until when the Leases are not asked, in Unix
	// nanoseconds.
	downUntil atomic.Int64
}

// Acquire waits for the named lease. It reports false, with no error,
// when the Leases cannot be asked: the caller then takes its database's
// lock instead. The error is ctx's.
func (l *Leaser) Acquire(ctx context.Context, name string) (store.Lease, bool, error) {
	if l.down() {
		return nil, false, nil
	}
	lease, err := l.Leases.Acquire(ctx, name)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		l.failed(ctx, err)
		return nil, false, nil
	}
	return lease, true, nil
}

// TryAcquire takes the named lease if it is free: held reports whether
// it did, and asked whether the Leases could be asked at all (when not,
// the caller tries its database's lock instead).
func (l *Leaser) TryAcquire(ctx context.Context, name string) (lease store.Lease, held, asked bool) {
	if l.down() {
		return nil, false, false
	}
	lease, held, err := l.Leases.TryAcquire(ctx, name)
	if err != nil {
		if ctx.Err() == nil {
			l.failed(ctx, err)
		}
		return nil, false, false
	}
	return lease, held, true
}

func (l *Leaser) down() bool {
	return time.Now().UnixNano() < l.downUntil.Load()
}

func (l *Leaser) failed(ctx context.Context, err error) {
	if was := l.downUntil.Swap(time.Now().Add(leasesRetry).UnixNano()); time.Now().UnixNano()-was > int64(leasesRetry) {
		// Once for an outage: the next failure within the retry's time
		// of this one's end is the same outage.
		slog.WarnContext(ctx, "urdr: the leases failed; using the database's locks until they answer again", "err", err)
	}
}

// Release releases a lease, within a time of its own: the work is done
// whether or not its context has ended.
func Release(ctx context.Context, lease store.Lease) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := lease.Release(rctx); err != nil {
		// It runs out by itself.
		slog.DebugContext(ctx, "urdr: releasing a lease failed", "err", err)
	}
}
