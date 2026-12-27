package ops

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/operator"
	"github.com/mashiro/urdr/recovery"
)

// RecordWork preserves the choices and tracked sends of an Action outside
// the backup. Register the same ledger on every owner before startup. An Action
// that has started without a ledger gets one with WithReplace, which waits until
// its tracked sends have an outcome. Its earlier work is not copied, except a
// decision or Step that a later delivery reads again. Take a new backup after
// the change: an older one does not name the ledger.
func RecordWork(ctx context.Context, action *urdr.Action, ledger recovery.WorkLedger) error {
	return operations(action).RecordWork(ctx, ledger)
}

// RecordSkips keeps operator and automatic skips of an Action outside the Cell
// backup. Register the same ledger on every owner of these processing IDs. The
// contract holds its identity, so the Cell refuses another one.
func RecordSkips(ctx context.Context, action *urdr.Action, ledger recovery.ActionSkipLedger) error {
	return operations(action).RecordSkips(ctx, ledger)
}

// ReconcileSend records what the destination decided about a send that
// ListPendingSends returned, for an operator. Pause the Action first, or leave
// it paused after a restore. A freeze for handover also stops new grants.
// Wait until the workers have returned their grants.
// Authenticate the operator before calling, and name them with urdr.WithActor.
//
// It asks the destination of remote, which must be the RemoteCommand that the
// Action sends with. A destination without a decision is an error, and the send
// stays unresolved: a delayed request can still arrive. ReconcileSend never
// sends the command, acknowledges the event or replaces a recorded decision.
// Once the Action is resumed, its handler gets the decision from
// RemoteCommand.Send. A repeated call returns the recorded decision.
// urdr.WithDecisionArchive permits a lookup of an archived decision if the
// destination has forgotten its copy.
func ReconcileSend[C, R proto.Message](ctx context.Context, remote *urdr.RemoteCommand[C, R], action *urdr.Action, send *v.PendingSend) (*v.Decision, error) {
	return operator.Of[operator.Remote](remote).ReconcileSend(ctx, operations(action), send)
}

// ConfirmWork looks up the final attempt in a fenced work ledger during
// recovery. It never executes a command. If the destination cannot confirm its
// decision, the ledger stays open and recovery.RestoreWork refuses to proceed.
func ConfirmWork[C, R proto.Message](ctx context.Context, remote *urdr.RemoteCommand[C, R], ledger recovery.WorkLedger, source, key string) (*v.Decision, error) {
	return operator.Of[operator.Remote](remote).ConfirmWork(ctx, ledger, source, key)
}

// CheckRemotes returns nil when this release has the RemoteCommand of every send
// without a decision, and otherwise an error that names the destinations and the
// Actions. Call it in a job of the new release before a deployment that leaves a
// RemoteCommand out, once no process sends with it any more. An event with such
// a send waits for a release that has the RemoteCommand. It changes nothing.
func CheckRemotes(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).CheckRemotes(ctx)
}
