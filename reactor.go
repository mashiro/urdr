package urdr

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
)

// Reactor reacts to events with side effects and commands, after they are
// stored. Each event is handled at least once: a reaction that fails is
// retried, and the reactor moves past an event only once its reaction
// succeeds. Commands a reaction sends or schedules carry ids derived from
// the event, so a retried reaction does not run them twice.
type Reactor struct {
	app      *App
	name     string
	handlers map[string][]reactionHandler

	mu  sync.Mutex
	err error
}

type reactionHandler func(ctx context.Context, r Record, c *cause) error

// NewReactor registers a reactor. Its name shares the namespace of
// projections.
func NewReactor(app *App, name string) *Reactor {
	app.addProjection(name)
	r := &Reactor{app: app, name: name, handlers: map[string][]reactionHandler{}}
	app.reactors = append(app.reactors, r)
	return r
}

// Reaction is an event to react to. It is the Cause of the commands the
// reaction sends or schedules.
type Reaction[E proto.Message] struct {
	Envelope[E]
	c *cause
}

func (r Reaction[E]) reaction() *cause { return r.c }

// Cause is what derives the ids of the commands a reaction sends or
// schedules: a Reaction.
type Cause interface {
	reaction() *cause
}

// cause numbers the commands one reaction to one event issues; a retried
// reaction issuing them in the same order gives them the same ids.
type cause struct {
	reactor  string
	position uint64
	issued   int
	tx       *sql.Tx
}

func (c *cause) nextKey() string {
	c.issued++
	return fmt.Sprintf("urdr/%s/%d/%d", c.reactor, c.position, c.issued)
}

// React makes the reactor handle the stream type's events with fn.
func React[S State[S, E], E proto.Message](r *Reactor, stream *Stream[S, E], fn func(ctx context.Context, r Reaction[E]) error) {
	r.handlers[stream.typ] = append(r.handlers[stream.typ], func(ctx context.Context, rec Record, c *cause) error {
		e, err := stream.decode(rec)
		if err != nil {
			return err
		}
		return fn(ctx, Reaction[E]{Envelope: Envelope[E]{
			Type:       rec.Stream.Type,
			ID:         rec.Stream.ID,
			Version:    rec.Version,
			Position:   rec.Position,
			RecordedAt: rec.RecordedAt,
			Event:      e,
		}, c: c})
	})
}

// Skip marks a reaction's error as final: the reactor records it and moves
// past the event instead of retrying.
func Skip(err error) error {
	return skipError{err}
}

type skipError struct{ err error }

func (e skipError) Error() string { return e.err.Error() }
func (e skipError) Unwrap() error { return e.err }

// Err returns the error the reactor is retrying, or nil.
func (r *Reactor) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err
}

func (r *Reactor) setErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.err = err
}

// Retries of a failing reaction wait from minRetry, doubling up to
// maxRetry.
const (
	minRetry = 100 * time.Millisecond
	maxRetry = time.Minute
)

func (r *Reactor) run(ctx context.Context) {
	var backoff time.Duration
	// One event per transaction: a side effect cannot roll back with a
	// failing batch.
	follow(ctx, r.app, r.name, 1, r.apply, func(ae applyError) bool {
		r.setErr(ae.err)
		backoff = min(max(backoff*2, minRetry), maxRetry)
		slog.WarnContext(ctx, "urdr: a reaction failed; retrying", "reactor", r.name, "in", backoff, "err", ae.err)
		return sleep(ctx, backoff)
	}, func() {
		backoff = 0
		r.setErr(nil)
	})
}

func (r *Reactor) apply(ctx context.Context, tx *sql.Tx, records []Record) error {
	for _, rec := range records {
		c := &cause{reactor: r.name, position: rec.Position, tx: tx}
		for _, h := range r.handlers[rec.Stream.Type] {
			err := h(ctx, rec, c)
			if se := (skipError{}); errors.As(err, &se) {
				slog.ErrorContext(ctx, "urdr: a reaction gave up on an event", "reactor", r.name, "position", rec.Position, "err", se.err)
				if err := r.app.store.Skip(ctx, tx, r.name, rec.Position, se.err.Error()); err != nil {
					return err
				}
				break
			}
			if err != nil {
				return applyError{0, fmt.Errorf("reactor %s at position %d (%s version %d): %w", r.name, rec.Position, rec.Stream, rec.Version, err)}
			}
		}
	}
	return nil
}

// maxScheduleWait bounds how long Run waits before checking the scheduled
// commands again.
const maxScheduleWait = time.Minute

// schedule runs scheduled commands when they are due.
func (a *App) schedule(ctx context.Context) {
	for {
		woken := a.due.wait()
		due, next, err := a.store.Due(ctx, batchSize)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.WarnContext(ctx, "urdr: reading scheduled commands failed; retrying", "err", err)
			if !sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		failed := false
		for _, s := range due {
			if !a.fire(ctx, s) {
				failed = true
			}
		}
		if len(due) == batchSize && !failed {
			continue
		}
		wait := maxScheduleWait
		if next >= 0 && next < wait {
			wait = next
		}
		if failed {
			wait = min(wait, retryDelay)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-woken:
		case <-t.C:
		}
		t.Stop()
	}
}

// fire runs a due command. A decision, accepted or rejected, clears it;
// an outage or a lost race leaves it for a retry, reported by false.
func (a *App) fire(ctx context.Context, s Scheduled) bool {
	run := a.commands[s.Command]
	if run == nil {
		slog.ErrorContext(ctx, "urdr: a scheduled command has no single binding", "command", s.Command, "key", s.Key)
		return false
	}
	err := run(ctx, s.Key, s.Data)
	if err != nil && !isDecision(err) {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: a scheduled command failed; retrying", "command", s.Command, "key", s.Key, "err", err)
		}
		return false
	}
	if err != nil {
		slog.InfoContext(ctx, "urdr: a scheduled command was rejected", "command", s.Command, "key", s.Key, "err", err)
	}
	if err := a.store.Unschedule(ctx, s.Key); err != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: clearing a scheduled command failed", "key", s.Key, "err", err)
		}
		return false
	}
	return true
}

// isDecision reports whether a command's error is its decision (recorded
// under its key) rather than an outage or a lost race.
func isDecision(err error) bool {
	return !slices.Contains([]connect.Code{
		connect.CodeInternal, connect.CodeUnknown, connect.CodeAborted, connect.CodeUnavailable,
		connect.CodeCanceled, connect.CodeDeadlineExceeded,
	}, connect.CodeOf(err))
}
