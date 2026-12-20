package engine

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/store"
)

// maxScheduleWait bounds how long Run waits before checking the scheduled
// commands again.
const maxScheduleWait = time.Minute

// Register lets scheduled commands of the named message type run through
// run, which returns the context it ran the command in (with its span),
// for what is logged about the outcome. It reports false when the type is
// already registered.
func (e *Engine) Register(name string, run func(ctx context.Context, s store.Scheduled) (context.Context, error)) bool {
	if _, ok := e.commands[name]; ok {
		return false
	}
	e.commands[name] = run
	return true
}

// RunScheduled invokes the registered command under its durable timer ID.
// An unbound command or a transient failure leaves the timer pending.
func (e *Engine) RunScheduled(ctx context.Context, sc store.Scheduled) bool {
	run, ok := e.commands[sc.Command]
	if !ok {
		return false
	}
	_, err := run(ctx, sc)
	return err == nil || IsDecision(connect.CodeOf(err))
}

// schedule runs scheduled commands when they are due.
func (e *Engine) schedule(ctx context.Context) {
	for {
		woken := e.due.wait()
		began := time.Now()
		due, next, err := e.Store.Due(ctx, BatchSize)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.WarnContext(ctx, "urdr: reading scheduled commands failed; retrying", "err", err)
			if !Sleep(ctx, retryDelay) {
				return
			}
			continue
		}
		// Running them changed when they are next due (put off, or claimed
		// still when a run was cut short): next is out of date.
		if len(due) > 0 {
			e.fireAll(ctx, due, began)
			continue
		}
		wait := maxScheduleWait
		if next >= 0 && next < wait {
			wait = next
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

// fireAll runs the due commands that Due claimed, since began, in a span
// ("urdr.schedule"): Due is what tells that some are due, so the span
// begins with it but is started after it, and a look that finds none due
// leaves no span. It is a trace of its own. Each command's own span is
// in the trace that scheduled it, linked to this one, and clearing or
// putting it off is under this one.
func (e *Engine) fireAll(ctx context.Context, due []store.Scheduled, began time.Time) {
	ctx, span := e.Tracer.Start(ctx, "urdr.schedule", trace.WithNewRoot(), trace.WithTimestamp(began), trace.WithAttributes(attribute.Int("urdr.due", len(due))))
	defer span.End()
	for _, s := range due {
		e.fire(ctx, s)
	}
}

// fire runs a due command. A decision, accepted or rejected, clears it; an
// outage, a lost race, or a command not bound in this process puts it off,
// longer each time, so it does not hold up the commands due after it.
// Either is done under the claim Due made, so that it leaves alone what
// replaced the command while it ran.
func (e *Engine) fire(ctx context.Context, s store.Scheduled) {
	run, ok := e.commands[s.Command]
	// The logs go out in the context the command ran in, under its trace.
	logCtx, err := ctx, error(nil)
	if ok {
		logCtx, err = run(ctx, s)
	} else {
		err = fmt.Errorf("%s is not bound to a command in this process", s.Command)
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil && !IsDecision(connect.CodeOf(err)) || !ok {
		slog.WarnContext(logCtx, "urdr: a scheduled command failed; putting it off", "command", s.Command, "key", s.Key, "err", err)
		if err := e.Store.PutOff(ctx, s); err != nil {
			slog.WarnContext(logCtx, "urdr: putting off a scheduled command failed", "key", s.Key, "err", err)
		}
		return
	}
	if err != nil {
		slog.InfoContext(logCtx, "urdr: a scheduled command was rejected", "command", s.Command, "key", s.Key, "err", err)
	}
	if err := e.Store.Done(ctx, s); err != nil && ctx.Err() == nil {
		slog.WarnContext(logCtx, "urdr: clearing a scheduled command failed", "key", s.Key, "err", err)
	}
}
