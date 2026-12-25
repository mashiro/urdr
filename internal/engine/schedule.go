package engine

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/store"
)

// Command runs the scheduled commands of one message type.
type Command struct {
	// Rules are the target rules that this process has for the command.
	Rules string
	// Accepts reports whether the command would run as it was scheduled.
	Accepts func(s store.Scheduled) bool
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

// Runs reports whether this process has the command under the target rules that
// it was scheduled with.
func (e *Engine) Runs(name, rules string) bool {
	c, ok := e.commands[name]
	return ok && c.Rules == rules
}

// Accepts reports whether this process can run the command. Runs only tells what
// follows from its name and its target rules.
func (e *Engine) Accepts(sc store.Scheduled) bool {
	return e.Runs(sc.Timer.Command, sc.TargetRules) && e.commands[sc.Timer.Command].Accepts(sc)
}

// Commands identifies what Runs accepts. Processes with the same value can run
// the same scheduled commands.
func (e *Engine) Commands() string {
	var all []byte
	for _, name := range slices.Sorted(maps.Keys(e.commands)) {
		all = fmt.Appendf(all, "%q %q\n", name, e.commands[name].Rules)
	}
	sum := sha256.Sum256(all)
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

// RunScheduled invokes a command that Accepts allows under its durable timer ID.
// An error that is not final (decision.Final) leaves the timer pending.
func (e *Engine) RunScheduled(ctx context.Context, sc store.Scheduled) bool {
	commandCtx, err := e.commands[sc.Timer.Command].Run(ctx, sc)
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
