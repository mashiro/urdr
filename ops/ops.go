// Package ops has the operations of whoever runs an urdr application: watching
// its background work, pausing and skipping, handing work from one release to
// the next, erasing streams, and keeping evidence for a restore.
//
// Handling commands, events and queries needs nothing from here. Call these
// functions from a deployment job, a runbook tool or a test, on an App with the
// same registrations as the running one. The CLI and the admin console do the
// common ones without code. Name the operator with urdr.WithActor.
package ops

import (
	"context"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/operator"
)

// Group is a View, an Action, a relay or a generation of a tracked View.
type Group interface {
	urdr.Follower
	operator.Target[operator.Group]
}

func operations(g Group) operator.Group { return operator.Of[operator.Group](g) }

// Pause stops new grants of the group, in every process. Outstanding work may
// still finish. A pause lasts until Resume, also over a restart.
func Pause(ctx context.Context, group Group) error { return operations(group).Pause(ctx) }

// Resume lets the group acquire grants again. Every failed event is due at once.
func Resume(ctx context.Context, group Group) error { return operations(group).Resume(ctx) }

// SkipFailed gives up on the failed event at position, or on that of the first
// failing shard if position is empty. The group never handles the event again.
// The Cell skips an event of an Action only if all its handlers there are
// optional (urdr.WithOptionalProcessing) and no send at the position is pending.
// A View cannot leave an event out. See OmitFailed for a tracked one.
func SkipFailed[G *urdr.Action | *urdr.Relay](ctx context.Context, group G, position string) error {
	return operations(any(group).(Group)).SkipFailed(ctx, position)
}

// SetHandlerVersion hands the relay to the processes registering version n,
// in every process and shard. Migrate and Run only raise the version. After a
// rollback, call it with the older release's version (0 without
// urdr.WithHandlerVersion) once no process of the newer release is left: one that
// starts later raises the version again. It fails with FailedPrecondition when
// the relay has never started or is already at n.
func SetHandlerVersion(ctx context.Context, relay *urdr.Relay, n int) error {
	return operations(relay).SetHandlerVersion(ctx, n)
}

// Parked is a stream that waits because an event of it failed, or waits for a
// View, while its group or relay goes on with other streams (urdr.WithMaxParked).
type Parked struct {
	Type, ID string
	// Version is that of the event, at Position. Later events follow in order.
	Version  uint64
	Position string
	// Error is what the event last failed with, Failures times in a row
	// since Since. They are zero while the stream catches up, as is Position.
	Error    string
	Failures int
	Since    time.Time
	// RetryAt is when it is tried again. It is zero when the stream waits for
	// an operator (urdr.WithMaxRetries). Nothing is retried during a pause.
	RetryAt time.Time
	// Waiting says that the event did not fail, but waits for a View
	// (urdr.WithPublicView, urdr.WithAppliedView) or for a process of a later
	// release (urdr.ReasonEventUnknown). Error says for what. Since is
	// when it began to wait, and Failures counts the ones before.
	Waiting bool
}

// ListParked lists one page of the streams of a group that wait because an event
// of theirs failed or waits (Parked.Waiting). Pass the next cursor as after to
// continue. The last page has an empty one, and none has more than 1000 streams.
// A page can be shorter than limit.
func ListParked(ctx context.Context, group Group, after string, limit int) (parked []Parked, next string, err error) {
	page, err := operations(group).ListParked(ctx, after, limit)
	if err != nil {
		return nil, "", err
	}
	parked = make([]Parked, len(page.GetStreams()))
	for i, f := range page.GetStreams() {
		parked[i] = Parked{Type: f.GetStreamType(), ID: f.GetStreamId(), Version: f.GetVersion(), Position: f.GetPosition(), Error: f.GetError(), Failures: int(f.GetFailures()), Since: micros(f.GetSinceMicros()), RetryAt: micros(f.GetRetryMicros()), Waiting: f.GetWaiting()}
	}
	return parked, page.GetNext(), nil
}

// micros reads a time that is zero when unset.
func micros(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.UnixMicro(n).UTC()
}
