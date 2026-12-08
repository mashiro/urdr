// Package relay is what the adapters share for a coord.Signal and
// coord.Leases given to them: publishing notices off the goroutine that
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

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
)

// callTimeout bounds one call of a Signal or of Leases given to an
// adapter: a service that accepts connections and never answers then
// costs each call this long rather than its client's own timeouts.
const callTimeout = time.Second

// Sender publishes notices to a Signal soon, off the caller's goroutine:
// the notices sent while one Publish runs, or within Interval of its
// start, go together in the next, each kind once. A Publish that fails loses its notices, which the listeners
// make up for the next time they look at the database. Each Publish is in
// a span, "urdr.notify", linked to the spans that sent its notices.
type Sender struct {
	Signal coord.Signal
	// Timeout bounds one Publish; callTimeout when it is zero.
	Timeout time.Duration
	// Interval is how long after one Publish began the next may begin:
	// the notices sent meanwhile go together in it, so that a busy
	// process publishes at most once an Interval, while the first notice
	// after a quiet while goes at once.
	Interval time.Duration
	// Tracer starts the spans; the global provider's when it is nil.
	Tracer *tracing.Tracer

	mu      sync.Mutex
	unsent  []coord.Notice
	causes  tracing.Links
	sending bool
}

// notifyOpts are how "urdr.notify" starts when it has no links.
var notifyOpts = []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindProducer)}

// Send publishes the notices soon. ctx is only looked at for the span
// that made the change.
func (s *Sender) Send(ctx context.Context, ns ...coord.Notice) {
	if len(ns) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.causes.Add(ctx)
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
	var last time.Time
	for {
		if !last.IsZero() {
			if wait := s.Interval - time.Since(last); wait > 0 {
				time.Sleep(wait)
			}
		}
		s.mu.Lock()
		ns := s.unsent
		s.unsent = nil
		if len(ns) == 0 {
			s.sending = false
			s.mu.Unlock()
			return
		}
		causes := s.causes.Take()
		s.mu.Unlock()
		last = time.Now()
		timeout := s.Timeout
		if timeout == 0 {
			timeout = callTimeout
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		// Most notices are sent with no recording span around: the
		// options are made only for the links there are.
		opts := notifyOpts
		if len(causes) > 0 {
			opts = []trace.SpanStartOption{notifyOpts[0], trace.WithLinks(causes...)}
		}
		ctx, span := s.Tracer.Start(ctx, "urdr.notify", opts...)
		if span.IsRecording() {
			span.SetAttributes(tracing.Notices(ns))
		}
		err := s.Signal.Publish(ctx, ns...)
		tracing.End(span, err)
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
	pending []coord.Notice
}

// NewInbox returns an empty Inbox.
func NewInbox() *Inbox {
	return &Inbox{Arrived: make(chan struct{}, 1)}
}

// Add puts a notice in the inbox; it never blocks.
func (b *Inbox) Add(n coord.Notice) {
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
func (b *Inbox) Take() []coord.Notice {
	b.mu.Lock()
	defer b.mu.Unlock()
	pending := b.pending
	b.pending = nil
	return pending
}

// listenRetry is how long after a Signal's Listen failed it is called
// again.
const listenRetry = time.Second

// ListenWait is how long Follow waits for a Signal to be listening: a
// Signal that takes longer is not waited for, since the caller's looks at
// the database find the changes meanwhile.
const ListenWait = time.Second

// Follow passes what the Signal's Listen announces to notify, from a
// goroutine of its own, until ctx ends; the channel it returns is closed
// once that goroutine has ended. It returns once the Signal is listening,
// so that the caller can say it is listening itself (NoticeListening) and
// be told of what changes from then on, or once the Signal's Listen has
// failed or ListenWait has passed: the caller's looks at the database
// then find the changes until the Signal listens. The NoticeListening
// Follow waited for is not passed to notify; a later one is, since
// notices may have been lost before it.
func Follow(ctx context.Context, sig coord.Signal, notify func(coord.Notice)) <-chan struct{} {
	settled := make(chan struct{})
	var once sync.Once
	// settle reports whether it is the first to say the wait is over.
	settle := func() (first bool) {
		once.Do(func() {
			first = true
			close(settled)
		})
		return first
	}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		listen(ctx, sig, func(n coord.Notice) {
			if n == coord.NoticeListening && settle() {
				return
			}
			notify(n)
		}, func() { settle() })
	}()
	wait := time.NewTimer(ListenWait)
	defer wait.Stop()
	select {
	case <-settled:
	case <-wait.C:
		settle()
	case <-ctx.Done():
	}
	return stopped
}

// listen passes what the Signal's Listen announces to notify until ctx
// ends, calling it again a while after each time it fails, and failed
// each time it has: the caller goes on looking at the database
// meanwhile, so a Signal that is down only makes it learn of changes
// later.
func listen(ctx context.Context, sig coord.Signal, notify func(coord.Notice), failed func()) {
	failing := false
	for {
		err := sig.Listen(ctx, func(n coord.Notice) {
			if n == coord.NoticeListening && failing {
				failing = false
				slog.InfoContext(ctx, "urdr: the signal is listening again")
			}
			notify(n)
		})
		if ctx.Err() != nil {
			return
		}
		failed()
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

// The waits between the tries of Acquire: short at first, for a lease
// held for one batch of reactions, then longer.
const (
	acquireWait    = 2 * time.Millisecond
	acquireWaitMax = 100 * time.Millisecond
)

// BriefWait is how long what an operator asked for (skipping or retrying
// a reaction) waits for a lease that a reactor holds before it goes on
// under the database's lock instead: a busy reactor releases its lease
// and takes it again at once, which one that tries every so often may
// never get in between.
const BriefWait = time.Second

// Leaser asks Leases for leases, each call within callTimeout, and, for
// leasesRetry after they failed, reports that there are none to be had,
// so that the caller uses its database's locks meanwhile rather than wait
// for an answer each time.
type Leaser struct {
	Leases coord.Leases
	// Tracer starts the spans of Acquire and Release; the global
	// provider's when it is nil.
	Tracer *tracing.Tracer

	// downUntil is until when the Leases are not asked, in Unix
	// nanoseconds.
	downUntil atomic.Int64
}

// Acquire waits for the named lease, trying again and again since a
// lease that runs out tells no one: for as long as it takes when within
// is zero, and for that long otherwise. It reports false, with no error,
// when the Leases cannot be asked or the lease was another's for the
// whole of within: the caller then takes its database's lock instead.
// The error is ctx's. The wait is in a span, "urdr.lease.acquire".
func (l *Leaser) Acquire(ctx context.Context, name string, within time.Duration) (lease coord.Lease, held bool, err error) {
	ctx, span := l.Tracer.Start(ctx, "urdr.lease.acquire", trace.WithAttributes(attribute.String("urdr.lease", name)))
	defer func() {
		if span.IsRecording() {
			span.SetAttributes(attribute.Bool("urdr.lease.held", held))
		}
		tracing.End(span, err)
	}()
	var deadline <-chan time.Time
	if within > 0 {
		t := time.NewTimer(within)
		defer t.Stop()
		deadline = t.C
	}
	wait := acquireWait
	for {
		lease, held, asked := l.TryAcquire(ctx, name)
		if err := ctx.Err(); err != nil {
			if held {
				Release(ctx, lease)
			}
			return nil, false, err
		}
		if held || !asked {
			return lease, held, nil
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-deadline:
			return nil, false, nil
		case <-time.After(wait):
		}
		wait = min(wait*2, acquireWaitMax)
	}
}

// TryAcquire takes the named lease if it is free: held reports whether
// it did, and asked whether the Leases could be asked at all (when not,
// the caller tries its database's lock instead).
func (l *Leaser) TryAcquire(ctx context.Context, name string) (lease coord.Lease, held, asked bool) {
	if l.down() {
		return nil, false, false
	}
	cctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	lease, held, err := l.Leases.TryAcquire(cctx, name)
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

// Release releases a lease the Leaser acquired, in a span,
// "urdr.lease.release".
func (l *Leaser) Release(ctx context.Context, name string, lease coord.Lease) {
	ctx, span := l.Tracer.Start(ctx, "urdr.lease.release", trace.WithAttributes(attribute.String("urdr.lease", name)))
	defer span.End()
	Release(ctx, lease)
}

// Release releases a lease, within a time of its own: the work is done
// whether or not its context has ended.
func Release(ctx context.Context, lease coord.Lease) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
	defer cancel()
	if err := lease.Release(rctx); err != nil {
		// It runs out by itself.
		slog.DebugContext(ctx, "urdr: releasing a lease failed", "err", err)
	}
}
