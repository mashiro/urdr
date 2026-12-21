package engine

import (
	"context"
	"log/slog"

	"connectrpc.com/connect/v2"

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
// An unbound command or a transient failure leaves the timer pending.
func (e *Engine) RunScheduled(ctx context.Context, sc store.Scheduled) bool {
	run, ok := e.commands[sc.Command]
	if !ok {
		return false
	}
	commandCtx, err := run(ctx, sc)
	if err != nil && IsDecision(connect.CodeOf(err)) {
		slog.WarnContext(commandCtx, "urdr: a scheduled command was rejected", "command", sc.Command, "err", err)
	}
	return err == nil || IsDecision(connect.CodeOf(err))
}
