package engine

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/store"
)

// Command runs the scheduled commands of one message type.
type Command struct {
	// Targets returns the streams that the command chooses for the request, or
	// an error if it cannot run it.
	Targets func(s store.Scheduled) ([]store.StreamRef, error)
	// Run returns the context it ran the command in (with its span), for what
	// is logged about the outcome.
	Run func(ctx context.Context, s store.Scheduled) (context.Context, error)
}

// Register lets scheduled commands of the named message type run through c. It
// reports false when the type is already registered.
func (e *Engine) Register(name string, c Command) bool {
	if _, ok := e.commands[name]; ok {
		return false
	}
	e.commands[name] = c
	return true
}

// Runs reports whether this process has the command.
func (e *Engine) Runs(name string) bool {
	_, ok := e.commands[name]
	return ok
}

// Targets returns the streams that this process runs the command on, or an error
// if it cannot run it. Runs only tells what follows from its name.
func (e *Engine) Targets(sc store.Scheduled) ([]store.StreamRef, error) {
	if !e.Runs(sc.Timer.Command) {
		return nil, fmt.Errorf("no command %q", sc.Timer.Command)
	}
	return e.commands[sc.Timer.Command].Targets(sc)
}

// Commands identifies what Runs accepts. Processes with the same value can run
// the same scheduled commands.
func (e *Engine) Commands() string {
	var all []byte
	for _, name := range slices.Sorted(maps.Keys(e.commands)) {
		all = fmt.Appendf(all, "%q\n", name)
	}
	sum := sha256.Sum256(all)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// RunScheduled invokes a command that Targets allows under its durable timer ID.
// An error that is not final (decision.Final) leaves the timer pending.
func (e *Engine) RunScheduled(ctx context.Context, sc store.Scheduled) cellstate.Ran {
	commandCtx, err := e.commands[sc.Timer.Command].Run(ctx, sc)
	switch {
	case err == nil:
		return cellstate.RanDone
	case decision.Rejected(err):
		slog.WarnContext(commandCtx, "urdr: a scheduled command was rejected", "command", sc.Timer.Command, "err", err)
		return cellstate.RanDone
	case decision.Final(err):
		slog.WarnContext(commandCtx, "urdr: a scheduled command can never run", "command", sc.Timer.Command, "err", err)
		return cellstate.RanDone
	case cellatomic.HasReason(err, cellatomic.EventUnknownReason):
		slog.InfoContext(commandCtx, "urdr: a scheduled command waits for a process of a later release", "command", sc.Timer.Command, "err", err)
		return cellstate.RanElsewhere
	default:
		slog.WarnContext(commandCtx, "urdr: a scheduled command failed and is tried again", "command", sc.Timer.Command, "attempts", sc.Attempts+1, "err", err)
		return cellstate.RanFailed
	}
}
