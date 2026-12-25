package engine

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// ReactionEffects supplies command dispatch and step persistence when running
// a single event outside the delivery loop. Send fills in missing stream IDs,
// each with its stream's newID.
type ReactionEffects interface {
	Send(command string, message proto.Message, refs []store.StreamRef, newID [2]func() string, authorize func() error) error
	StartStep(name string)
	RecordStep(context.Context, store.Step) (store.Step, error)
	// History returns the encoded events of the stream before the one reacted
	// to, for a handler that takes the state.
	History() [][]byte
}

// ErrNoHandler reports a stream without a registered reaction.
var ErrNoHandler = errors.New("no handler")

// ReactionOutcome contains the changes produced by a successful reaction.
type ReactionOutcome struct {
	Timers  []TimerChange
	Skipped string
}

// TimerChange is the last change of one timer that a reaction declared.
type TimerChange struct {
	Timer store.TimerName
	// ProcessingID is the handler that declared it, empty in a reactor.
	ProcessingID string
	// Schedule is nil for a cancellation.
	Schedule *v.ScheduledRequest
}

// ReactionRunner binds a reactor's handlers to its stream type contract.
// Embedding it gives engine access without exposing a public Reactor method.
type ReactionRunner[S any] func(context.Context, S, store.Record, ReactionEffects, map[string]store.Step) (ReactionOutcome, error)

func (run ReactionRunner[S]) runner() ReactionRunner[S] { return run }

// ReactionTarget exposes the test entry point of a group or reactor.
type ReactionTarget[S any] interface{ runner() ReactionRunner[S] }

// Runner returns the single-event entry point of a registered reactor.
func Runner[S any](r ReactionTarget[S]) ReactionRunner[S] { return r.runner() }
