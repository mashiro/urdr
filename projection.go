package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

// Envelope is an event with where it is stored.
type Envelope[E proto.Message] struct {
	// Type is the stream type, e.g. "cart".
	Type string
	// ID is the stream id, e.g. "42".
	ID string
	// Version is the event's version in its stream.
	Version uint64
	// Position is the event's global position.
	Position uint64
	// RecordedAt is when the event was stored.
	RecordedAt time.Time
	Event      E
}

// Projection is an Inline or a Background projection.
type Projection interface {
	on(streamType string, h recordHandler)
}

// On makes the projection apply the stream type's events with fn.
func On[S State[S, E], E proto.Message](p Projection, stream *Stream[S, E], fn func(ctx context.Context, tx *sql.Tx, e Envelope[E]) error) {
	p.on(stream.typ, func(ctx context.Context, tx *sql.Tx, r Record) error {
		e, err := stream.decode(r)
		if err != nil {
			return err
		}
		return fn(ctx, tx, Envelope[E]{
			Type:       r.Stream.Type,
			ID:         r.Stream.ID,
			Version:    r.Version,
			Position:   r.Position,
			RecordedAt: r.RecordedAt,
			Event:      e,
		})
	})
}

// Inline is a projection applied in the command's transaction: its tables
// are current when the command returns, and its failure fails the command.
type Inline struct {
	app  *App
	name string
}

// NewInline registers an inline projection.
func NewInline(app *App, name string) *Inline {
	app.addProjection(name)
	return &Inline{app: app, name: name}
}

func (p *Inline) on(streamType string, h recordHandler) {
	p.app.inline[streamType] = append(p.app.inline[streamType], func(ctx context.Context, tx *sql.Tx, r Record) error {
		if err := h(ctx, tx, r); err != nil {
			return fmt.Errorf("projection %s at %s version %d: %w", p.name, r.Stream, r.Version, err)
		}
		return nil
	})
}

// Background is a projection applied by Run after the command, in global
// order; its tables may lag.
type Background struct {
	app      *App
	name     string
	handlers map[string][]recordHandler

	mu  sync.Mutex
	err error
}

// NewBackground registers a background projection.
func NewBackground(app *App, name string) *Background {
	app.addProjection(name)
	b := &Background{app: app, name: name, handlers: map[string][]recordHandler{}}
	app.background = append(app.background, b)
	return b
}

func (p *Background) on(streamType string, h recordHandler) {
	p.handlers[streamType] = append(p.handlers[streamType], h)
}

// PositionHeader carries the position a query waits for a background
// projection to reach.
const PositionHeader = "Urdr-Position"

// Await waits until the projection has applied the event at the position in
// the request's Urdr-Position header, so a query reads the client's own
// writes. It returns at once without the header.
func (p *Background) Await(ctx context.Context, req connect.AnyRequest) error {
	h := req.Header().Get(PositionHeader)
	if h == "" {
		return nil
	}
	position, err := strconv.ParseUint(h, 10, 64)
	if err != nil {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%s: %w", PositionHeader, err))
	}
	if position == 0 {
		return nil
	}
	w := waiter{app: p.app}
	for {
		woken := p.app.wake.wait()
		if err := p.Err(); err != nil {
			return internal(err)
		}
		reached, err := p.app.store.Reached(ctx, p.name, position)
		if errors.Is(err, ErrUnknownPosition) {
			return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("%s: no event at %d", PositionHeader, position))
		}
		if err != nil {
			return internal(err)
		}
		if reached {
			return nil
		}
		// Events this projection waits on may be held back too.
		if !w.wait(ctx, woken, true) {
			return ctx.Err()
		}
	}
}

// Err returns why the projection stopped in this process, or nil.
func (p *Background) Err() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

// batchSize is how many events a background projection applies per
// transaction.
const batchSize = 100

func (p *Background) run(ctx context.Context) {
	follow(ctx, p.app, p.name, batchSize, p.apply, func(ae applyError) bool {
		// The batch rolled back; apply the events before the failing one.
		if ae.index > 0 {
			if _, _, err := p.app.store.Advance(ctx, p.name, ae.index, p.apply); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "urdr: applying the events before a failing one failed", "projection", p.name, "err", err)
			}
		}
		p.stop(ctx, ae.err)
		return false
	}, func() {})
}

func (p *Background) apply(ctx context.Context, tx *sql.Tx, records []Record) error {
	for i, r := range records {
		for _, h := range p.handlers[r.Stream.Type] {
			if err := h(ctx, tx, r); err != nil {
				return applyError{i, fmt.Errorf("projection %s at position %d (%s version %d): %w", p.name, r.Position, r.Stream, r.Version, err)}
			}
		}
	}
	return nil
}

// stop records why the projection stopped and wakes its waiters.
func (p *Background) stop(ctx context.Context, err error) {
	slog.ErrorContext(ctx, "urdr: a projection stopped on an event it cannot apply", "projection", p.name, "err", err)
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
	p.app.wake.broadcast()
}

// applyError is a projection failing on the event at index in its batch, as
// opposed to the database failing.
type applyError struct {
	index int
	err   error
}

func (e applyError) Error() string { return e.err.Error() }
func (e applyError) Unwrap() error { return e.err }

// heldDelay bounds how long a follower waits before checking again for
// events held back by an older transaction, whose commit may not be
// announced (it may be in another database).
const heldDelay = 500 * time.Millisecond

// pollInterval bounds how long a follower waits between checks while this
// process is not listening for notifications (Run is not running here).
const pollInterval = 100 * time.Millisecond

// waiter waits for events to read: a notification, a recheck while events
// are held back, or a poll while not listening.
type waiter struct {
	app  *App
	held time.Duration
}

// wait waits until woken or a recheck is due, reporting false if ctx ends.
func (w *waiter) wait(ctx context.Context, woken <-chan struct{}, held bool) bool {
	d := time.Duration(-1)
	if held {
		w.held = min(max(w.held*2, time.Millisecond), heldDelay)
		d = w.held
	} else {
		w.held = 0
	}
	if !w.app.listening.Load() && (d < 0 || d > pollInterval) {
		d = pollInterval
	}
	var timeout <-chan time.Time
	if d >= 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-woken:
	case <-timeout:
	}
	return true
}

// follow advances the named projection or reactor until ctx ends: limit
// events per transaction through apply. When apply fails on an event,
// failed decides whether to keep going; ok is called after each success.
func follow(ctx context.Context, app *App, name string, limit int,
	apply func(context.Context, *sql.Tx, []Record) error, failed func(applyError) bool, ok func()) {
	w := waiter{app: app}
	for {
		woken := app.wake.wait()
		n, held, err := app.store.Advance(ctx, name, limit, apply)
		if ctx.Err() != nil {
			return
		}
		if ae := (applyError{}); errors.As(err, &ae) {
			if !failed(ae) {
				return
			}
			continue
		}
		if err != nil {
			slog.WarnContext(ctx, "urdr: advancing failed; retrying", "name", name, "err", err)
			if !sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		ok()
		if n == limit {
			continue
		}
		if !w.wait(ctx, woken, held) {
			return
		}
	}
}
