package ops

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/operator"
)

// Erasure is an operation that erases one stream from the Cell and from every
// tracked View that applies it. BeginErasure starts one and FindErasure
// finds it again. Complete or Abort ends it.
type Erasure interface {
	// OperationID returns the ID that BeginErasure was given.
	OperationID() string
	// StreamType returns the type of the stream.
	StreamType() string
	// StreamID returns the ID of the stream.
	StreamID() string
	// Decided tells whether the operation was past the point of no return when
	// this process last asked. Then Abort fails, and only Complete ends it.
	Decided() bool
	// Complete waits until everything has handled the stream, tries the erasure
	// in each View of the App, decides the operation, and then erases from
	// these Views and from the Cell. It returns nil when the stream is gone
	// everywhere, also when that happened before.
	//
	// Views of another App are its own business: Complete waits until that App
	// has called it for the same operation. Keep the workers of all subscribers
	// running.
	//
	// When ctx ends first or a function of urdr.OnErase fails, the operation
	// stays: call Complete again, from any process, or Abort. The stream takes
	// no command until then. Once the operation is decided, only Complete can
	// end it. The error is like that of EmissionChange.Complete.
	Complete(ctx context.Context) error
	// Abort ends the operation without erasing anything, and the stream takes
	// commands again. It returns nil when the operation was aborted before, and
	// fails with FailedPrecondition once it is decided.
	Abort(ctx context.Context) error
}

// BeginErasure starts to erase a stream for good: its events, snapshots, unique
// claims and steps in the Cell, and what the tracked Views keep of it. It fixes
// the Views that take part, with all of their generations. Each needs
// urdr.OnErase for the stream type in the App that has it.
//
// From then on commands on the stream fail with Unavailable. The operation
// waits, as Stream.Delete does, until every started subscriber and every group
// of the App has passed the last event, subject to urdr.WithIgnoredSubscribers.
// It also keeps out new subscribers that would still get events of this stream
// type and switches of these Views, until it ends.
//
// An event that such a subscriber still has to handle can need a command on this
// same stream, for example from an Action. That command waits for the end of the
// operation, and the operation waits for the event. Then Abort, let the
// subscriber finish and begin again, or name it with urdr.WithIgnoredSubscribers.
//
// It waits for every scheduled command, too, that targets the stream or that one
// of its events scheduled. Cancel these or let them run before. While the stream
// is closed, Schedule for it fails with Unavailable.
//
// operationID names the erasure for good. Calling again with it, from any
// process, returns the same operation, also when it has ended.
//
// A handler without a tracked View has to erase what it keeps by itself, for
// example when it observes an event that says so.
func BeginErasure[S urdr.State[S, E], E proto.Message](ctx context.Context, stream *urdr.Stream[S, E], id, operationID string, opts ...urdr.DeleteOption) (Erasure, error) {
	return operator.Of[operator.Stream[urdr.DeleteOption]](stream).BeginErasure(ctx, id, operationID, opts...)
}

// FindErasure finds the operation that BeginErasure began with this ID, in any
// process and also after its end. It fails with NotFound when there is none.
func FindErasure(ctx context.Context, app *urdr.App, operationID string) (Erasure, error) {
	return operator.Of[operator.App](app).Erasure(ctx, operationID)
}

// ListErasures returns the operations that have not ended. After a crash, call
// Complete or Abort on each of them.
func ListErasures(ctx context.Context, app *urdr.App) ([]Erasure, error) {
	running, err := operator.Of[operator.App](app).Erasures(ctx)
	if err != nil {
		return nil, err
	}
	all := make([]Erasure, len(running))
	for i, e := range running {
		all[i] = e
	}
	return all, nil
}

// ReapplyErasures erases from the tracked Views of this App everything that the
// ledger of the App (urdr.WithErasureLedger) says was erased. Call it after the
// application's database was restored and the Cell was not, before any process
// uses the database. A View whose Cell was restored does the same by itself
// when it registers.
func ReapplyErasures(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).ReapplyErasures(ctx)
}
