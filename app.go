// Package urdr builds CQRS + Event Sourcing applications: commands decide
// events from a stream's state, projections turn events into tables, and
// queries read them. See docs/API.md.
package urdr

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// App holds an application's streams and projections. Register them before
// calling Run and serving requests.
type App struct {
	store       Store
	maxAttempts int
	retention   time.Duration
	streams     map[string]bool
	projections map[string]bool
	inline      map[string][]recordHandler
	background  []*Background
	reactors    []*Reactor
	// commands runs scheduled commands by message name; nil marks a
	// message bound to more than one command.
	commands map[string]func(ctx context.Context, key string, data []byte) error
	// wake announces appended events and advanced projections; due, new
	// scheduled commands.
	wake, due signal
	// listening reports whether notifications are arriving in this process.
	listening atomic.Bool
}

// recordHandler applies one stored event to a projection.
type recordHandler func(ctx context.Context, tx *sql.Tx, r Record) error

// Option configures an App.
type Option func(*App)

// WithMaxAttempts sets how many times a command is decided before losing
// the race for its stream is reported as Aborted (5 by default).
func WithMaxAttempts(n int) Option {
	return func(a *App) { a.maxAttempts = n }
}

// WithCommandIDRetention sets how long an Idempotency-Key's outcome is kept
// (forever by default).
func WithCommandIDRetention(d time.Duration) Option {
	return func(a *App) { a.retention = d }
}

// New returns an App storing its events through the adapter.
func New(store Store, opts ...Option) *App {
	a := &App{
		store:       store,
		maxAttempts: 5,
		streams:     map[string]bool{},
		projections: map[string]bool{},
		inline:      map[string][]recordHandler{},
		commands:    map[string]func(context.Context, string, []byte) error{},
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Migrate creates urdr's own tables. The application's read-model tables are
// its own to create.
func (a *App) Migrate(ctx context.Context) error {
	return a.store.Migrate(ctx)
}

// Run runs the background projections, the reactors and the scheduled
// commands, and purges expired command ids when a retention is set, until
// ctx ends.
func (a *App) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Go(func() { a.listen(ctx) })
	for _, b := range a.background {
		wg.Go(func() { b.run(ctx) })
	}
	for _, r := range a.reactors {
		wg.Go(func() { r.run(ctx) })
	}
	wg.Go(func() { a.schedule(ctx) })
	if a.retention > 0 {
		wg.Go(func() { a.purge(ctx) })
	}
	wg.Wait()
	return nil
}

// retryDelay is how long Run waits before retrying after a database error.
const retryDelay = time.Second

func (a *App) listen(ctx context.Context) {
	for {
		err := a.store.Listen(ctx, func(n Notice) {
			a.listening.Store(true)
			switch n {
			case NoticeListening:
				a.wake.broadcast()
				a.due.broadcast()
			case NoticeEvents:
				a.wake.broadcast()
			case NoticeScheduled:
				a.due.broadcast()
			}
		})
		a.listening.Store(false)
		if ctx.Err() != nil {
			return
		}
		slog.WarnContext(ctx, "urdr: listening for new events failed; retrying", "err", err)
		// Catch up on whatever was missed while not listening.
		a.wake.broadcast()
		a.due.broadcast()
		if !sleep(ctx, retryDelay) {
			return
		}
	}
}

func (a *App) purge(ctx context.Context) {
	every := max(min(a.retention, time.Hour), time.Minute)
	for {
		if err := a.store.Purge(ctx, a.retention); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: purging expired command ids failed", "err", err)
		}
		if !sleep(ctx, every) {
			return
		}
	}
}

func (a *App) addProjection(name string) {
	if a.projections[name] {
		panic(fmt.Sprintf("urdr: projection %q is already registered", name))
	}
	a.projections[name] = true
}

// applyInline is the Append callback running the inline projections of the
// stream type.
func (a *App) applyInline(streamType string) func(context.Context, *sql.Tx, []Record) error {
	handlers := a.inline[streamType]
	return func(ctx context.Context, tx *sql.Tx, records []Record) error {
		for _, r := range records {
			for _, h := range handlers {
				if err := h(ctx, tx, r); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// sleep waits for d, reporting false if ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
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
	ch chan struct{}
}

// wait returns a channel closed by the next broadcast.
func (s *signal) wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *signal) broadcast() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}
