// Package recovery isolates the storage of a Cell after a restore from a
// backup, reports what it holds and opens it again.
//
// A restored database looks like the original at an earlier time. If an
// application simply opens it, a new event can take the ID of one that the
// restore removed, and an old token, cursor or grant can apply to an event it
// never named. The steps here prevent that:
//
//  1. Stop every process of the application and revoke its database access.
//     Restore the backup.
//  2. Isolate ends the epoch of the backup and names a new one. It fences every
//     Cell that was opened before, revokes the grants and pauses the
//     subscribers. No Cell opens until Resume, and a subscriber that the backup
//     does not have starts paused too.
//  3. Inspect checks the storage. It cannot tell what happened after the backup,
//     such as which events were sent to other systems. Find that out before the
//     next step.
//  4. Resume opens the storage. The subscribers stay paused, and an operator
//     resumes them one by one.
//
// Nothing here resumes by itself.
package recovery

import (
	"context"
	"io"

	"github.com/mashiro/urdr/store"
)

// Storage gives an operator access to the storage of one Cell. It works while
// no Cell can open the storage. Its calls are safe to repeat after a lost
// answer. A registry write can survive a failed storage transaction. If the
// name was consumed without the corresponding change, isolate in a new epoch.
type Storage interface {
	io.Closer
	// Isolate ends the current epoch at the last event of each shard and starts
	// the given one, which comes from NewEpoch. It keeps the source and the IDs
	// of the events. A call with the same epoch completes an earlier one.
	Isolate(ctx context.Context, epoch string) error
	// Inspect reads the whole storage. It refuses one that is not isolated.
	Inspect(ctx context.Context) (*Report, error)
	// Resume lets Cells open the storage again. It takes the epoch of Isolate,
	// inspects the storage once more and refuses one with problems.
	Resume(ctx context.Context, epoch string) error
}

// NewEpoch returns a name for the history after a restore. Write it down
// outside the restored storage before Isolate, to repeat the call with the same
// value. Use the same external EpochRegistry on every recovery host so that
// a backup cannot reuse a later name. Give the application's own
// databases the same epoch.
func NewEpoch() string { return store.NewEpoch() }

// Report is what Inspect found.
type Report struct {
	Source string
	// Epoch is the one that Isolate started. Previous ended with the restore.
	Epoch, Previous string
	// Events counts the positions that the log kept, deleted events included.
	Events uint64
	// Subscribers are all paused. They are the names that have progress in the
	// storage or were ever paused or resumed there.
	Subscribers []string
	// Problems stop Resume. Repair the storage or restore another backup.
	Problems []Problem
}

// Problem is a contradiction in the storage.
type Problem struct{ Check, Detail string }
