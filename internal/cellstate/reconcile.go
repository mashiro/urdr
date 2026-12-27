package cellstate

import (
	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// CheckReconcile validates an operator's evidence before the adapter reads the
// lane.
func CheckReconcile(r *v.ReconcileEffectRequest) error {
	if !cellatomic.ValidName(r.GetSubscriber()) || r.GetSourceEpoch() == "" || r.GetAttempt() == 0 || !r.HasDecision() {
		return connect.NewError(connect.CodeInvalidArgument, "a reconciliation needs the subscriber, the epoch, the attempt and the decision of its destination")
	}
	return checkSend(r.GetSend(), r.GetDecision())
}

// SendMarker is the key under which the Cell indexes the unresolved send. The
// sends of one event are next to each other.
func SendMarker(s *v.EffectSend) string {
	return sendMarkers(s.GetPosition()) + s.GetResend().GetCommandId()
}

func sendMarkers(position string) string { return OutstandingPrefix + Component(position) + "/" }

// StoppedLane is what a Cell read, in one transaction, about the lane of a
// subscriber that gets no more work until somebody lets it go on.
type StoppedLane struct {
	// Stopped tells whether the lane gets no new grant.
	Stopped bool
	// Granted tells whether a grant from before the stop is still valid.
	Granted bool
	// Generation is the entry version of the subscriber's marker, and with it
	// the number of the stop.
	Generation uint64
	Effects    PendingEffects
	// Record and Marker are the entries of EffectKey and SendMarker.
	Record, Marker *v.StateEntry
}

// ReconciledEffect is what to commit in the transaction that read the lane,
// together with the deletion of the marker.
type ReconciledEffect struct {
	Record  *v.StateEntry
	Effects PendingEffects
	Audit   []*v.StateChange
}

// Reconcile records a decision for the last attempt of an unresolved send. It
// changes nothing, and returns no change, if the Cell already has the same one.
func (l StoppedLane) Reconcile(shard int, r *v.ReconcileEffectRequest) (*v.ReconcileEffectResponse, *ReconciledEffect, error) {
	record, err := ReadEffect(l.Record)
	if err != nil {
		return nil, nil, err
	}
	if record == nil {
		// Whatever a restore removed is not for this operation to restore.
		return nil, nil, connect.NewError(connect.CodeNotFound, "the Cell has no record of this send")
	}
	if !cellatomic.SameSend(record.GetSend(), r.GetSend()) {
		return nil, nil, otherSend()
	}
	if record.GetAttempt() != r.GetAttempt() {
		return nil, nil, connect.NewError(connect.CodeAborted, "the effect attempt changed")
	}
	if record.HasDecision() {
		if !proto.Equal(record.GetDecision(), r.GetDecision()) {
			return nil, nil, otherDecision()
		}
		return v.ReconcileEffectResponse_builder{Record: record}.Build(), nil, nil
	}
	if !l.Stopped {
		return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "pause the Action before reconciling its send")
	}
	if l.Granted {
		return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "a worker still has a grant from before the pause; try again once it ended")
	}
	if l.Generation != r.GetGeneration() {
		return nil, nil, connect.NewError(connect.CodeAborted, "the Action was resumed, paused or changed since this evidence was collected")
	}
	var waiting outstanding
	if l.Marker.GetVersion() == 0 || Decode(l.Marker, &waiting) != nil || waiting.Attempt != record.GetAttempt() {
		return nil, nil, damagedEffects()
	}
	if waiting.Subscriber != r.GetSubscriber() {
		return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "the send belongs to another Action")
	}
	effects, err := l.Effects.resolved(record.GetSend().GetPosition())
	if err != nil {
		return nil, nil, err
	}
	record = DecideSend(record, r.GetDecision())
	next, err := nextEffect(l.Record, record)
	if err != nil {
		return nil, nil, err
	}
	outcome := " accepted"
	if r.GetDecision().GetOutcome() == v.Decision_OUTCOME_REJECTED {
		outcome = " rejected"
	}
	return v.ReconcileEffectResponse_builder{Record: record}.Build(), &ReconciledEffect{
		Record: next, Effects: effects,
		Audit: audit(shard, Request{
			Kind: RequestReconcileSend, Name: r.GetSubscriber(), Position: record.GetSend().GetPosition(),
			Evidence: record.GetSend().GetResend().GetCommandId() + outcome, Actor: r.GetActor(),
		}),
	}, nil
}

// NoLane tells that a subscriber never started.
func NoLane(name string) error {
	return connect.Errorf(connect.CodeNotFound, "subscriber %q never started", name)
}
