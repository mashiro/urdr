package cellatomic

import (
	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Reasons of the errors about the target of a command. They cross an RPC
// (WithReason).
const (
	// SourceMismatchReason is of a request for another log.
	SourceMismatchReason = "SOURCE_MISMATCH"
	// EpochEndedReason is of a request from before a restore.
	EpochEndedReason = "EPOCH_ENDED"
	// OutcomeUnknownReason is of a request whose outcome a restore may have
	// removed.
	OutcomeUnknownReason = "OUTCOME_UNKNOWN"
	// OverloadedReason is of a command that found the queue of its stream
	// full.
	OverloadedReason = "TARGET_OVERLOADED"
	// StreamDeletedReason is of a command on a deleted stream.
	StreamDeletedReason = "STREAM_DELETED"
	// RowsChangedReason marks a command whose rows of a list are other ones now.
	RowsChangedReason = "ROWS_CHANGED"
	// RowsOutdatedReason marks a command that was decided on a version of a list
	// that does not have the current rows of all streams.
	RowsOutdatedReason = "ROWS_OUTDATED"
	// EventUnknownReason is of a command that a release did not decide, because it
	// does not know a stored event that the decision depends on.
	EventUnknownReason = "EVENT_UNKNOWN"
	// EventKnownNowhereReason comes before EventUnknownReason if no running process
	// knows the event.
	EventKnownNowhereReason = "EVENT_KNOWN_NOWHERE"
	// ClosedReason: an operation keeps the event closed for now.
	ClosedReason = "EMISSION_CLOSED"
)

// SourceMismatch refuses a request for another log.
func SourceMismatch() error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the request is for another source"), SourceMismatchReason)
}

// CheckSource refuses a request that names the log of another source.
func CheckSource(r interface{ GetSource() string }, source string) error {
	if s := r.GetSource(); s != "" && s != source {
		return SourceMismatch()
	}
	return nil
}

// CheckCommit refuses a commit for another log or another epoch.
func CheckCommit(r *v.CommitDecisionRequest, source, epoch string) error {
	if err := checkEffect(r); err != nil {
		return err
	}
	if err := CheckSource(r, source); err != nil {
		return err
	}
	if e := r.GetEpoch(); e != "" && e != epoch {
		return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the request is from another epoch of the database"), EpochEndedReason)
	}
	return nil
}
