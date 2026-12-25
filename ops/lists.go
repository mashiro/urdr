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
func PrepareLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).PrepareLists(ctx)
}

// RetireLists removes the lists, and the versions of lists, that this release
// does not have, from the stream types that it has. Call it when no process of
// the former release is left: until then every command also records for them that
// a row is outdated. Calling it too early costs time but no data. A process that
// still uses a list makes its rows once more.
//
// Of one list the Cell keeps at most four versions. A fifth one replaces the
// oldest.
func RetireLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).RetireLists(ctx)
}
