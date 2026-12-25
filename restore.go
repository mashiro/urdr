package urdr

import (
	"errors"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
)

// TokenExpired reports whether err, also from an RPC, refuses a command token
// because its query period is over. The command stays committed. Read without
// waiting, or ask about one event by its position.
func TokenExpired(err error) bool { return cellatomic.IsTokenExpired(err) }

// BeforeRestore reports whether err, also from an RPC, refuses something from
// before the database was restored from a backup:
//
//   - A command token. Send the same command ID again to learn whether the
//     database still has the command.
//   - A cursor of a subscription. The events after the restore point are gone,
//     so decide where to start again.
//   - This process. Reopen the Cell. A token or cursor in the request may
//     still be valid. The Cell reports FailedPrecondition and the App can
//     return Aborted when the restore interrupted a command.
//   - Work that a handler or a schedule took before the restore and does through
//     an App that was opened after it.
//   - A generation of a tracked View. Its tables can hold events that are gone.
//     Rebuild the View as a new generation (TrackedView.BeginRebuild).
func BeforeRestore(err error) bool {
	return cellatomic.IsTokenRestored(err) || cellatomic.IsCursorRestored(err) || cellatomic.IsRestored(err) || emission.IsRestored(err) || cellatomic.IsViewRestored(err)
}

// undecided keeps a restore from looking like a decision. The storage refuses a
// process from before it with FailedPrecondition, which ends a command, a timer
// or a remote call as a business rule would. Handlers and callers get Aborted
// with the same reason, because the restore has decided nothing about their work.
func undecided(err error) error {
	switch e, ok := errors.AsType[*connect.Error](err); {
	case emission.IsRestored(err):
		return emission.Restored()
	case ok && cellatomic.IsRestored(err):
		return cellatomic.WithReason(connect.NewError(connect.CodeAborted, e.Message()), cellatomic.RestoredReason)
	}
	return err
}
