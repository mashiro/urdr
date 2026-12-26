// Package operator lets package ops reach the operations that package urdr
// implements, without making them part of the API of package urdr.
package operator

import (
	"context"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/recovery"
)

// Access gives package ops the operations of the type that embeds it.
type Access[T any] func() T

func (a Access[T]) access() T { return a() }

// Target is a type that embeds an Access.
type Target[T any] interface{ access() T }

// Of returns the operations of x.
func Of[T any](x Target[T]) T { return x.access() }

// ViewAccess is Access for a tracked View, which embeds the Access of its group
// too.
type ViewAccess[Tx any] func() View[Tx]

func (a ViewAccess[Tx]) viewAccess() View[Tx] { return a() }

// OfView returns the operations of a tracked View.
func OfView[Tx any](x interface{ viewAccess() View[Tx] }) View[Tx] { return x.viewAccess() }

// App has the operations of an App.
type App interface {
	ReadStatus(ctx context.Context) (adminsvc.Status, error)
	CheckEmission(ctx context.Context) error
	BeginEmissionChange(ctx context.Context, operationID string, r EmissionRequest) (EmissionChange, error)
	AbortEmissionChange(ctx context.Context, operationID string) error
	Erasure(ctx context.Context, operationID string) (Erasure, error)
	Erasures(ctx context.Context) ([]Erasure, error)
	ReapplyErasures(ctx context.Context) error
	PrepareLists(ctx context.Context) error
	CheckLists(ctx context.Context) error
	RetireLists(ctx context.Context) error
}

// EmissionRequest is what an emission change does besides following the release.
type EmissionRequest struct {
	Ended  []*v.EndedProcessing
	Groups []GroupChange
}

// GroupChange gives a group to this release. Into are the ones that split off.
type GroupChange struct {
	Group Group
	Into  []Group
}

// EmissionChange is a change of the emission contract that has begun.
type EmissionChange interface {
	Complete(ctx context.Context) error
}

// Group has the operations of a View, an Action or a relay.
type Group interface {
	Pause(ctx context.Context) error
	Resume(ctx context.Context) error
	ListParked(ctx context.Context, after string, limit int) (*v.ListParkedResponse, error)
	SkipFailed(ctx context.Context, position string) error
	SetHandlerVersion(ctx context.Context, n int) error
	RecordSkips(ctx context.Context, ledger recovery.ActionSkipLedger) error
	RecordWork(ctx context.Context, ledger recovery.WorkLedger) error
	ReconcileFixedSends(ctx context.Context) ([]UnresolvedSend, error)
	CheckFormerRemotes(ctx context.Context) error
}

// UnresolvedSend is a delivered event with sends that have no known decision.
type UnresolvedSend struct {
	Position     string
	Type, ID     string
	Version      uint64
	ProcessingID string
	Err          error
}

// Stream has the operations of a Stream. O is urdr.DeleteOption.
type Stream[O any] interface {
	BeginErasure(ctx context.Context, id, operationID string, opts ...O) (Erasure, error)
}

// Erasure is an erasure of a stream that has begun.
type Erasure interface {
	OperationID() string
	StreamType() string
	StreamID() string
	Decided() bool
	Complete(ctx context.Context) error
	Abort(ctx context.Context) error
}

// Remote has the operations of a RemoteCommand.
type Remote interface {
	ReconcileSend(ctx context.Context, action Group, send *v.PendingSend) (*v.Decision, error)
	ConfirmWork(ctx context.Context, ledger recovery.WorkLedger, source, key string) (*v.Decision, error)
}

// View has the operations of a tracked View.
type View[Tx any] interface {
	BeginSwitch(ctx context.Context, operationID string) (ViewSwitch[Tx], error)
	BeginRebuild(ctx context.Context, operationID string) (ViewSwitch[Tx], error)
	AbortSwitch(ctx context.Context, operationID string) error
	Retire(ctx context.Context, generation string) error
	AllowOmissions(ctx context.Context, ledger recovery.SkipLedger) error
	// OmitFailed returns a urdr.ViewResult.
	OmitFailed(ctx context.Context, position, operation, actor string) (int, error)
}

// ViewSwitch is a switch of the public generation that has begun.
type ViewSwitch[Tx any] interface {
	Complete(ctx context.Context, compare func(ctx context.Context, tx Tx) error) error
}
