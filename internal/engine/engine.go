// Package engine is what runs behind urdr's API: executing commands,
// following events for projections, reactors and subscriptions, running
// scheduled commands, and listening for what changed.
//
// It works on stored records and callbacks, never on an application's
// types; turning records into typed events and calling typed handlers is
// the urdr package's.
package engine

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/internal/tracing"
	"github.com/mashiro/urdr/store"
)

// BatchSize is how many events are read or applied at a time.
const BatchSize = 100

// retryDelay is how long a loop waits before retrying after a database
// error.
const retryDelay = time.Second

// Engine runs an application's commands and background work on a store.
type Engine struct {
	Store       store.Store
	MaxAttempts int
	// Retention is how long command outcomes are kept; 0 keeps them
	// forever.
	Retention time.Duration
	// Tracer starts the spans of the background work that is the
	// engine's own (waiting for a projection, running the due scheduled
	// commands, backing off, purging); the global provider's unless set
	// before the engine is used.
	Tracer trace.Tracer

	// recent holds fingerprints of recently recorded command ids. Each slot
	// is padded to a cache line to avoid false sharing across concurrent
	// commands. A match only selects which database operation to try first.
	recent  [1024]paddedUint64
	keySeed maphash.Seed

	// commands runs scheduled commands by message name.
	commands map[string]func(ctx context.Context, s store.Scheduled) (context.Context, error)
	// wake announces appended events; advanced, projections that advanced
	// or stopped; due, new scheduled commands; resumed, stopped projections'
	// failures forgotten; requested, new requests.
	wake, advanced, due, resumed, requested signal
	// listening reports whether notifications are arriving in this process.
	listening atomic.Bool
	// tails shares reads between the Tails at the same position.
	tails sharedReads
	// rounds are the projections' rounds in this process, which Await
	// learns from.
	rounds rounds
}

// New returns an Engine on the store.
func New(s store.Store) *Engine {
	return &Engine{
		Store:       s,
		keySeed:     maphash.MakeSeed(),
		MaxAttempts: 5,
		Tracer:      otel.GetTracerProvider().Tracer(tracing.Scope),
		commands:    map[string]func(context.Context, store.Scheduled) (context.Context, error){},
	}
}

type paddedUint64 struct {
	v atomic.Uint64
	_ [56]byte
}

// keySlot selects the slot shared by ids with the same low hash bits.
func (e *Engine) keySlot(key string) (*atomic.Uint64, uint64) {
	hash := maphash.String(e.keySeed, key)
	return &e.recent[hash&uint64(len(e.recent)-1)].v, hash
}

func (e *Engine) recentKey(key string) bool {
	slot, hash := e.keySlot(key)
	return slot.Load() == hash
}

func (e *Engine) rememberKey(key string) {
	slot, hash := e.keySlot(key)
	slot.Store(hash)
}

// Run listens for changes, runs the followers and, when schedules says
// so, the scheduled commands, and purges expired command outcomes and old
// requests, until ctx ends. None of it is in the span Run was called in,
// which lasts as long as the process: the work that has a span is a
// trace of its own, and the looks that find nothing to do have none
// around their statements.
func (e *Engine) Run(ctx context.Context, schedules bool, followers ...func(context.Context)) {
	ctx = tracing.Detached(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { e.Listen(ctx) })
	for _, f := range followers {
		wg.Go(func() { f(ctx) })
	}
	if schedules {
		wg.Go(func() { e.schedule(ctx) })
	}
	wg.Go(func() { e.purge(ctx) })
	wg.Wait()
}

// Listen wakes what waits on the store's notices, retrying while
// listening fails, until ctx ends. Run listens; a process that only tails
// events listens itself. As Run's work, the listening is not in the
// span Listen was called in.
func (e *Engine) Listen(ctx context.Context) {
	ctx = tracing.Detached(ctx)
	for {
		err := e.Store.Listen(ctx, func(n coord.Notice) {
			e.listening.Store(true)
			switch n {
			case coord.NoticeListening:
				e.wake.tell(n)
				e.advanced.tell(n)
				e.due.broadcast()
				e.resumed.broadcast()
				e.requested.broadcast()
			case coord.NoticeEvents:
				e.wake.tell(n)
			case coord.NoticeAdvanced:
				e.advanced.tell(n)
			case coord.NoticeScheduled:
				e.due.broadcast()
			case coord.NoticeResumed:
				e.resumed.broadcast()
			case coord.NoticeRequested:
				e.requested.broadcast()
			case coord.NoticeCommitted:
				// The adapter's own: nothing to read yet.
			}
		})
		e.listening.Store(false)
		if ctx.Err() != nil {
			return
		}
		slog.WarnContext(ctx, "urdr: listening for new events failed; retrying", "err", err)
		// Catch up on whatever was missed while not listening.
		e.wake.broadcast()
		e.advanced.broadcast()
		e.due.broadcast()
		e.resumed.broadcast()
		e.requested.broadcast()
		if !Sleep(ctx, retryDelay) {
			return
		}
	}
}

// RequestRetention is how long finished requests are kept.
const RequestRetention = 30 * 24 * time.Hour

func (e *Engine) purge(ctx context.Context) {
	every := time.Hour
	if e.Retention > 0 {
		every = max(min(e.Retention, every), time.Minute)
	}
	for {
		e.purgeOnce(ctx)
		if !Sleep(ctx, every) {
			return
		}
	}
}

// rootOpts start a span that is a trace of its own, whatever span Run
// was called in.
var rootOpts = []trace.SpanStartOption{trace.WithNewRoot()}

// purgeOnce purges what is old enough, in a span of its own trace, which
// fails when either purge does.
func (e *Engine) purgeOnce(ctx context.Context) {
	ctx, span := e.Tracer.Start(ctx, "urdr.purge", rootOpts...)
	var failed []error
	defer func() { tracing.End(span, errors.Join(failed...)) }()
	if e.Retention > 0 {
		if err := e.Store.Purge(ctx, e.Retention); err != nil && ctx.Err() == nil {
			failed = append(failed, err)
			slog.WarnContext(ctx, "urdr: purging expired command ids failed", "err", err)
		}
	}
	if err := e.Store.PurgeRequests(ctx, RequestRetention); err != nil && ctx.Err() == nil {
		failed = append(failed, err)
		slog.WarnContext(ctx, "urdr: purging old requests failed", "err", err)
	}
}

// Resumed returns a channel closed when a stopped projection's failure may
// have been forgotten, or a failure being retried skipped
// (coord.NoticeResumed).
func (e *Engine) Resumed() <-chan struct{} {
	return e.resumed.wait()
}

// Requested returns a channel closed when work may have been requested
// (coord.NoticeRequested).
func (e *Engine) Requested() <-chan struct{} {
	return e.requested.wait()
}

// Advanced wakes whatever waits for projections to advance in this process.
func (e *Engine) Advanced() {
	e.advanced.broadcast()
}

// Sleep waits for d, reporting false if ctx ends first.
func Sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// signal wakes every waiter at once.
type signal struct {
	mu sync.Mutex
	// next is what the next broadcast ends; nil when nothing waits.
	next *wakeup
	// gen counts the broadcasts.
	gen uint64
}

// wakeup is one broadcast of a signal, for those that began to wait
// before it.
type wakeup struct {
	// done is closed by the broadcast.
	done chan struct{}
	// notice is the notice the broadcast was for, which came at the time
	// at, when by is true; they are set before done is closed. A
	// broadcast that no notice made leaves by false.
	notice coord.Notice
	at     time.Time
	by     bool
}

// told returns the notice that ended the wait and when it came; ok is
// false while the wait has not ended, and when no notice ended it. It is
// the first notice since the wait began: later ones end later waits.
func (w *wakeup) told() (n coord.Notice, at time.Time, ok bool) {
	select {
	case <-w.done:
		return w.notice, w.at, w.by
	default:
		return 0, time.Time{}, false
	}
}

// tell is broadcast for a notice the store's Listen brought, which the
// spans of the work it wakes then name (tracing.Notified).
func (s *signal) tell(n coord.Notice) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next != nil {
		s.next.notice, s.next.at, s.next.by = n, time.Now(), true
	}
	s.end()
}

// wait returns a channel closed by the next broadcast.
func (s *signal) wait() <-chan struct{} {
	w, _ := s.waitGen()
	return w.done
}

// waitGen returns the next broadcast, and how many broadcasts there were
// before it.
func (s *signal) waitGen() (*wakeup, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next == nil {
		s.next = &wakeup{done: make(chan struct{})}
	}
	return s.next, s.gen
}

// generation returns how many broadcasts there were.
func (s *signal) generation() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.gen
}

func (s *signal) broadcast() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.end()
}

// end ends the wait of everything that waits, with s.mu held.
func (s *signal) end() {
	s.gen++
	if s.next != nil {
		close(s.next.done)
		s.next = nil
	}
}

// PartitionName is the name partition i of a reactor's n records its
// position under: the reactor's own when it has one partition.
func PartitionName(reactor string, i, n int) string {
	if n == 1 {
		return reactor
	}
	return fmt.Sprintf("%s#%d/%d", reactor, i, n)
}

// SplitPartition returns the reactor and the partition a PartitionName
// names; ok is false for the name of a reactor that is not partitioned.
func SplitPartition(name string) (reactor string, i int, ok bool) {
	reactor, part, ok := strings.Cut(name, "#")
	if !ok {
		return name, 0, false
	}
	index, _, _ := strings.Cut(part, "/")
	i, err := strconv.Atoi(index)
	if err != nil {
		return name, 0, false
	}
	return reactor, i, true
}
