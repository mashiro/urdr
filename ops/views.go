package ops

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/operator"
	"github.com/mashiro/urdr/recovery"
)

// ViewSwitch is an operation that makes another generation of a tracked View
// public. Complete or AbortSwitch ends it.
type ViewSwitch[Tx any] interface {
	// Complete waits until both generations have applied everything up to the
	// cut and the Actions with urdr.WithPublicView have handled all events that
	// needed the former generation. Then it keeps both generations from
	// writing, calls compare and makes the new one public. It returns nil at
	// once when that happened before.
	//
	// Compare gets one snapshot of the application's database, in which both
	// generations are at the same cut. Return an error if the new one is not
	// what you expect: compare counts, keys and totals, and take into account
	// what the new contract changes on purpose. After a rebuild only the new
	// generation can be there. An error aborts the switch for good, and the
	// former generation goes on. An erasure in the tables of the View meanwhile
	// aborts it too. Compare runs again after a crash or when the database was
	// away.
	//
	// Keep the workers of both generations and of the Actions running until it
	// returns. When ctx ends first, the operation stays: call Complete again,
	// from any process, or AbortSwitch. The error is like that of
	// EmissionChange.Complete. Once the new generation is public, only Complete
	// can end the operation. Queries can read it from then on.
	Complete(ctx context.Context, compare func(ctx context.Context, tx Tx) error) error
}

// BeginSwitch starts to replace the public generation of a View by view,
// another one in the same database. Let view catch up first, because the
// operation holds back work: until Complete or AbortSwitch, commands that store
// events for an Action with urdr.WithPublicView on this View fail with
// Unavailable. All other events stay open. Both generations stop at a common
// cut of the log, which is behind the last of the events that were closed.
//
// operationID names the switch for good. Calling again with it, from any process
// of the release, returns the same operation, also when it has ended. The Cell
// runs one operation at a time, together with those of BeginEmissionChange.
//
// The operation also waits for an Action that no release has any more, because
// nothing tells the Cell that it will not come back.
//
// To go back to the former generation, switch to it in the same way. Keep it
// running until then, and see Retire.
func BeginSwitch[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], operationID string) (ViewSwitch[Tx], error) {
	return operator.OfView[Tx](view).BeginSwitch(ctx, operationID)
}

// BeginRebuild starts to replace a public generation whose tables or evidence
// are lost by view, which was built from the log anew. It does not wait for
// what needs the lost generation. Instead no Action with urdr.WithPublicView on
// this View runs until the end of the operation. Then they go on with the
// evidence of view, under the same processing IDs and effect keys.
//
// If such an Action has events left, view must have the same handlers, cases,
// revision and order as the lost generation, and start before these events.
// Otherwise Complete aborts the operation. The lost generation is retired.
//
// A generation from before a change of an upcaster gets no more events, so
// BeginSwitch cannot replace it, and BeginRebuild can. Its own upcaster does not
// have to be the same.
//
// BeginRebuild needs no TrackedView of the lost generation, which this App may
// be unable to register. Otherwise it is like BeginSwitch.
func BeginRebuild[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], operationID string) (ViewSwitch[Tx], error) {
	return operator.OfView[Tx](view).BeginRebuild(ctx, operationID)
}

// AbortSwitch ends a switch or a rebuild of this View without its change. The
// former generation stays public, and everything goes on as before. Any
// generation of the View can call it. It returns nil when the operation was
// aborted before, and FailedPrecondition once the new generation is public.
func AbortSwitch[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], operationID string) error {
	return operator.OfView[Tx](view).AbortSwitch(ctx, operationID)
}

// Retire ends a generation of this View, named as in urdr.NewTrackedView, which
// no longer has to be in the App. It never runs or writes again, and its name
// is used up. After Retire returned nil, the application may drop its tables.
//
// It fails with NotFound for a generation that never was, and with
// FailedPrecondition for the one that the Cell serves and
// while an Action that waits for the View has events for which only an older
// generation has evidence. Without the former generation nothing can switch back.
func Retire[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], generation string) error {
	return operator.OfView[Tx](view).Retire(ctx, generation)
}

// AllowOmissions lets an operator leave out updates of this generation
// (OmitFailed). Call it before starting the View, with a ledger outside both
// backup sets. The contract holds its identity, so later generations must use
// the same ledger.
func AllowOmissions[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], ledger recovery.SkipLedger) error {
	return operator.OfView[Tx](view).AllowOmissions(ctx, ledger)
}

// OmitFailed leaves out the update for the failed event at position, for good.
// Authenticate the operator before calling. Pass a fresh operation ID and the
// actor's identity, and preserve both for every retry, even if an answer is
// lost. urdr.ViewApplied means the ordinary update committed first.
func OmitFailed[Tx any](ctx context.Context, view *urdr.TrackedView[Tx], position, operation, actor string) (urdr.ViewResult, error) {
	result, err := operator.OfView[Tx](view).OmitFailed(ctx, position, operation, actor)
	return urdr.ViewResult(result), err
}
