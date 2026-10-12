package engine

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"connectrpc.com/connect"

	"github.com/mashiro/urdr/store"
)

// maxScheduleWait bounds how long Run waits before checking the scheduled
// commands again.
const maxScheduleWait = time.Minute

// Register lets scheduled commands of the named message type run through
// run, unless the type is registered more than once.
func (e *Engine) Register(name string, run func(ctx context.Context, key string, data []byte) error) {
	if _, ok := e.commands[name]; ok {
		e.commands[name] = nil
		return
	}
	e.commands[name] = run
}

// Schedulable reports whether the named message type has exactly one
// command to run it.
func (e *Engine) Schedulable(name string) bool {
	return e.commands[name] != nil
}

// schedule runs scheduled commands when they are due.
func (e *Engine) schedule(ctx context.Context) {
	for {
		woken := e.due.wait()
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
		failed := false
		for _, s := range due {
			if !e.fire(ctx, s) {
				failed = true
			}
		}
		if len(due) == BatchSize && !failed {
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
func (e *Engine) fire(ctx context.Context, s store.Scheduled) bool {
	run := e.commands[s.Command]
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
	if err := e.Store.Unschedule(ctx, s.Key); err != nil {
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
