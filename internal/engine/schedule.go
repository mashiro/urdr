package engine

import (
	"context"
	"log/slog"

	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/store"
)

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
// An unbound command or an error that is not final (decision.Final) leaves
// the timer pending.
func (e *Engine) RunScheduled(ctx context.Context, sc store.Scheduled) bool {
	run, ok := e.commands[sc.Timer.Command]
	if !ok {
		return false
	}
	commandCtx, err := run(ctx, sc)
	switch {
	case err == nil:
		return true
	case decision.Rejected(err):
		slog.WarnContext(commandCtx, "urdr: a scheduled command was rejected", "command", sc.Timer.Command, "err", err)
		return true
	case decision.Final(err):
		slog.WarnContext(commandCtx, "urdr: a scheduled command can never run", "command", sc.Timer.Command, "err", err)
		return true
	default:
		slog.WarnContext(commandCtx, "urdr: a scheduled command failed and is tried again", "command", sc.Timer.Command, "attempts", sc.Attempts+1, "err", err)
		return false
	}
}
