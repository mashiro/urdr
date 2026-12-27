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
// It also makes a few of the rows that were there once more and compares them.
// FailedPrecondition when one comes out differently: the code has changed and the
// version has not (urdr.WithListVersion).
func PrepareLists(ctx context.Context, app *urdr.App) error {
	return operator.Of[operator.App](app).PrepareLists(ctx)
}
