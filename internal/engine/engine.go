package engine

import (
	"context"
	"time"

	"github.com/mashiro/urdr/store"
)

// BatchSize is how many events are read or applied at a time.
const BatchSize = 100

// Engine keeps per-App command turns, retry limits and scheduled handlers.
type Engine struct {
	MaxAttempts int
	// commands runs scheduled commands by message name.
	commands map[string]func(ctx context.Context, s store.Scheduled) (context.Context, error)
	// turns are the turns of this process's commands on each stream.
	turns turns
	// copies are the runs of each request in this process.
	copies copies
}

// New returns an Engine with the default retry budget and queue limit.
func New() *Engine {
	return &Engine{
		MaxAttempts: 5,
		turns:       turns{limit: 128},
		commands:    map[string]func(context.Context, store.Scheduled) (context.Context, error){},
	}
}

// LimitQueues sets how many commands may wait for one stream.
func (e *Engine) LimitQueues(n int) { e.turns.limit = n }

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
