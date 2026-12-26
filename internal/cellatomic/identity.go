package cellatomic

import (
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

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
	// OtherEpochReason is of a request whose recorded outcome is from another
	// epoch than its first attempt.
	OtherEpochReason = "OUTCOME_OF_OTHER_EPOCH"
	// TargetRulesReason is of a request that another version of the command's
	// target rules made.
	TargetRulesReason = "TARGET_RULES_CHANGED"
	// ResendExpiredReason is of a prepared request that no process of the Cell
	// decides any more, because it may have forgotten its outcome.
	ResendExpiredReason = "RESEND_EXPIRED"
	// ResendUndecidedReason is of a prepared request that this process does
	// not decide now, but that it or another one may decide later.
	ResendUndecidedReason = "RESEND_UNDECIDED"
	// RequestChangedReason is of a prepared request that is not what was
	// prepared any more.
	RequestChangedReason = "REQUEST_CHANGED"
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
	// EffectSentReason is of a command for an effect that began as a request to
	// another application. The record of that send has the decision.
	EffectSentReason = "EFFECT_SENT"
	// EventUnknownReason is of a command that a release did not decide, because it
	// does not know a stored event that the decision depends on.
	EventUnknownReason = "EVENT_UNKNOWN"
	// EventKnownNowhereReason comes before EventUnknownReason if no running process
	// knows the event.
	EventKnownNowhereReason = "EVENT_KNOWN_NOWHERE"
	// ClosedReason: an operation keeps the stream or the event closed for now.
	ClosedReason = "EMISSION_CLOSED"
)

// owned is a request that may name the log it is for.
type owned interface {
	GetSource() string
	GetEpoch() string
}

// SourceMismatch refuses a request for another log.
func SourceMismatch() error {
	return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the request is for another source"), SourceMismatchReason)
}

// CheckSource refuses a request that names the log of another source.
func CheckSource(r owned, source string) error {
	if s := r.GetSource(); s != "" && s != source {
		return SourceMismatch()
	}
	return nil
}

// CheckEpoch refuses a request that names an epoch other than the current
// one. For a lookup it applies only when no outcome was found, which a restore
// may have removed.
func CheckEpoch(r owned, epoch string) error {
	if e := r.GetEpoch(); e != "" && e != epoch {
		return WithReason(connect.NewError(connect.CodeFailedPrecondition, "the request is from another epoch of the database"), EpochEndedReason)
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
	return CheckEpoch(r, epoch)
}

// Identity describes the log of a Cell that keeps outcomes for the retention,
// or forever without one.
func Identity(source, epoch string, retention time.Duration, now time.Time) *v.IdentityResponse {
	id := v.IdentityResponse_builder{Source: source, Epoch: epoch}
	if retention > 0 {
		id.OutcomeRetention = durationpb.New(retention)
		id.DecideBefore = timestamppb.New(now.Add(retention))
	}
	return id.Build()
}
