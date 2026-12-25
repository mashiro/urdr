package engine

import (
	"context"
	"time"
)

// Decision is what a command's handler can ask its context for.
type Decision struct {
	Now      time.Time
	StreamID string
}

type decisionKey struct{}

// WithDecision returns ctx for running a command.
func WithDecision(ctx context.Context, d Decision) context.Context {
	return context.WithValue(ctx, decisionKey{}, d)
}

// DecisionFrom returns the decision that ctx runs, if it runs one.
func DecisionFrom(ctx context.Context) (Decision, bool) {
	d, ok := ctx.Value(decisionKey{}).(Decision)
	return d, ok
}
