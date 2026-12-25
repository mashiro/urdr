package ops

import (
	"context"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/operator"
)

// PrepareLists makes the rows of the stored events for every urdr.List of this
// release, and returns once a page can be read. Call App.Migrate before. Commands
// go on meanwhile, also those of the former release. Several processes can call
// it at once, and a call that ends early loses nothing. urdr.Run does it before it
// serves.
//
// It also compares a few of the rows that were there, as CheckLists does with all.
func PrepareLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).PrepareLists(ctx)
}

// CheckLists makes every row of every urdr.List of this release once more and
// compares it with the stored one. FailedPrecondition when one comes out
// differently: the code has changed and the version has not
// (urdr.WithListVersion). Call it in a job before a deployment, after
// PrepareLists: a list without the rows of all stored events is Unavailable. It
// takes as long as making a new list does, and changes nothing.
func CheckLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).CheckLists(ctx)
}

// RetireLists removes the lists, and the versions of lists, that this release
// does not have, from the stream types that it has. Until then every command also
// records for them that a row is outdated. Without a call they go by themselves
// once no process has used them for 24 hours. Call it when no process of the
// former release is left and you do not want to go back to it. Calling it too
// early costs time but no data. A process that still uses a list makes its rows
// once more.
//
// Of one list the Cell keeps at most four versions. A fifth one replaces the
// oldest.
func RetireLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).RetireLists(ctx)
}
