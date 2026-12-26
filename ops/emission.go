package ops

import (
	"context"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/operator"
)

// EmissionChange is an operation that makes the emission contract of the Cell
// follow this release. Complete or AbortEmissionChange ends it.
type EmissionChange interface {
	// Complete rebuilds the unique claims that the change affects from the
	// stored events, waits until the required processing under the former
	// contract has handled everything before the change, and then activates the
	// new contract. A stream that it parked for a later event can make it wait
	// too. It returns nil at once when the operation was activated before.
	//
	// It hands each group of WithReplace and WithSplit over once the former
	// owner has no failed event left that only it can handle, and no effect
	// without a known outcome (RemoteCommand.Send). Its workers get no more
	// events then. Complete waits for those that are still busy, for at most
	// the time of one grant after they stop, and makes what they do later fail.
	// The group stands still in between, also when ctx ends.
	//
	// Keep the workers of the former release running until it returns. A
	// handler among them that stores events which the change has closed cannot
	// finish, and neither can the change: abort it. Complete logs what it waits
	// for. When ctx ends first, or the server ends the call for its own
	// deadline, the events stay closed: call Complete again, or
	// AbortEmissionChange. The error is DeadlineExceeded or Canceled then,
	// matches the one of the context, and says what the Cell answered last.
	// Complete aborts the operation when the stored events do not allow it: it
	// returns AlreadyExists when two streams claim one value under the new
	// rules, and FailedPrecondition when this release cannot read an event that
	// may have claims, or when another group has taken a name or processing ID
	// meanwhile.
	Complete(ctx context.Context) error
}

// EmissionChangeOption configures BeginEmissionChange.
type EmissionChangeOption func(*operator.EmissionRequest)

// WithEndedProcessing ends the obligation of a View or an Action to handle the
// events of a stream type (urdr.WithRequiredProcessing). processingID is the
// one of urdr.On, and empty for a View. Taking the handler out of the code does
// not end it, so that nobody drops the work by mistake.
func WithEndedProcessing(subscriber, processingID, streamType string) EmissionChangeOption {
	return func(r *operator.EmissionRequest) {
		r.Ended = append(r.Ended, v.EndedProcessing_builder{Subscriber: subscriber, ProcessingId: processingID, StreamType: streamType}.Build())
	}
}

// WithReplace gives a View or an Action, which another release has started
// under the same name, to this release. The group keeps its position and its
// parked streams, and the handlers keep their work by processing ID. A handler
// or an event case that the new group leaves out has to be ended with
// WithEndedProcessing, unless it is required: then its events stay closed until
// a release has the handler again. A tracked View changes by a new generation
// instead.
func WithReplace[G *urdr.View | *urdr.Action](group G) EmissionChangeOption {
	if group == nil {
		panic("ops: WithReplace needs a View or an Action")
	}
	change := operator.GroupChange{Group: operations(any(group).(Group))}
	return func(r *operator.EmissionRequest) { r.Groups = append(r.Groups, change) }
}

// WithSplit is WithReplace for an Action some of whose handlers move to other
// Actions of this release. The names of these must be new. Every one of them
// goes on where the first one is, and handles the parked streams too. An Action
// that keeps the order of a shard (urdr.WithMaxParked(0)) cannot split.
func WithSplit(from *urdr.Action, into ...*urdr.Action) EmissionChangeOption {
	if from == nil || len(into) == 0 {
		panic("ops: WithSplit needs an Action and those that split off")
	}
	change := operator.GroupChange{Group: operations(from)}
	for _, to := range into {
		change.Into = append(change.Into, operations(to))
	}
	return func(r *operator.EmissionRequest) { r.Groups = append(r.Groups, change) }
}

// BeginEmissionChange starts the change of the emission contract to what app
// registers: another version of Upcast or of ClaimUnique, required
// processing for a stream type that has events, the end of an obligation, or
// another owner of a View or an Action (WithReplace, WithSplit). Commands that
// store the events that the change affects fail with Unavailable until Complete
// or AbortEmissionChange. All other events stay open.
//
// operationID names the change for good. Calling again with it, from any
// process of the release, returns the same operation, also when it has ended.
// The Cell runs one operation at a time.
func BeginEmissionChange(ctx context.Context, app *urdr.App, operationID string, opts ...EmissionChangeOption) (EmissionChange, error) {
	var r operator.EmissionRequest
	for _, opt := range opts {
		opt(&r)
	}
	return operator.Of[operator.App](app).BeginEmissionChange(ctx, operationID, r)
}

// AbortEmissionChange ends an operation without its change and opens the events
// again under the former contract. Any release can call it. It returns nil when
// the operation was aborted before, and FailedPrecondition once it is active.
func AbortEmissionChange(ctx context.Context, app *urdr.App, operationID string) error {
	return operator.Of[operator.App](app).AbortEmissionChange(ctx, operationID)
}

// CheckEmission returns what the release of app cannot do under the emission
// contract of the Cell, or nil. The commands of a stream type that it names
// fail with Unavailable, and its groups do not take the events of a stream type
// that is upcast in another way. BeginEmissionChange makes the contract follow
// this release. It also names the events that this release stores and that no
// release has read before it, and the stored ones that it does not know
// (urdr.ReadsOnly, urdr.Ignorable). It fails too while a process runs that does not
// know an event which this release stores. Run it before a rollout to stop one that
// needs an operation or another release first.
func CheckEmission(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).CheckEmission(ctx)
}
