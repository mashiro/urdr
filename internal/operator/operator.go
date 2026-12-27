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

// App has the operations of an App.
type App interface {
	ReadStatus(ctx context.Context) (adminsvc.Status, error)
	CheckEmission(ctx context.Context) error
	BeginEmissionChange(ctx context.Context, operationID string, r EmissionRequest) (EmissionChange, error)
	AbortEmissionChange(ctx context.Context, operationID string) error
	PrepareLists(ctx context.Context) error
	CheckLists(ctx context.Context) error
	RetireLists(ctx context.Context) error
	CheckRemotes(ctx context.Context) error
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
}

// Remote has the operations of a RemoteCommand.
type Remote interface {
	ReconcileSend(ctx context.Context, action Group, send *v.PendingSend) (*v.Decision, error)
	ConfirmWork(ctx context.Context, ledger recovery.WorkLedger, source, key string) (*v.Decision, error)
}
