package urdr

import "github.com/mashiro/urdr/internal/cellatomic"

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
//   - This process. Every call fails until it opens the Cell again. A token or
//     a cursor in the request can still be good. Such an error has the code
//     FailedPrecondition, and not InvalidArgument.
//   - A generation of a tracked View. Its tables can hold events that are gone.
//     Build the View again under a new name.
func BeforeRestore(err error) bool {
	return cellatomic.IsTokenRestored(err) || cellatomic.IsCursorRestored(err) || cellatomic.IsRestored(err) || cellatomic.IsViewRestored(err)
}
