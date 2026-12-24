package cellstate

import (
	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Granted is what a Cell read, in one transaction, about the grant and the
// event that a handler acts on. The Cell has checked that the grant is current
// and that the event is one of it.
type Granted struct {
	Subscriber string
	// ContractID is what the lane names, and Contract the entry of ContractKey.
	ContractID string
	Contract   *v.StateEntry
	// Failure is the entry of FailureKey.
	Failure *v.StateEntry
	// Event is nil once it was deleted.
	Event   *v.ClusterRecord
	CatchUp *CatchUp
}

// FailureKey names the entry that tells which events of a grant were skipped.
func FailureKey(name string, catch *CatchUp) string {
	if catch != nil {
		return ParkedKey(name, catch.Stream)
	}
	return Failing(name)
}

// handler returns the handler of an Action that takes the event. It is nil for
// a reactor, which has no contract.
func (g Granted) handler(processingID string) (*v.GroupHandler, error) {
	if g.Event == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the triggering event was deleted")
	}
	if c := g.CatchUp; c != nil && (c.Stream != recordStream(g.Event) || g.Event.GetVersion() < c.From || g.Event.GetVersion() > c.Through) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "position outside the parked grant")
	}
	contract, err := readContract(g.Subscriber, g.Contract)
	if err != nil {
		return nil, err
	}
	if ContractID(contract) != g.ContractID {
		return nil, ContractDamaged(g.Subscriber)
	}
	if contract == nil {
		return nil, nil
	}
	for _, h := range contract.GetHandlers() {
		if !contract.GetView() && h.GetProcessingId() == processingID && h.GetStreamType() == g.Event.GetStreamType() {
			return h, nil
		}
	}
	return nil, connect.NewError(connect.CodeFailedPrecondition, "the Action does not own this processing ID for the stream")
}

// CheckEffect allows a tracked send only to the handler that it names.
func (g Granted) CheckEffect(r *v.RecordEffectRequest) error {
	h, err := g.handler(r.GetSend().GetProcessingId())
	if err == nil && h == nil {
		err = connect.NewError(connect.CodeFailedPrecondition, "a tracked send requires an Action")
	}
	return err
}

// TimerCause returns the event that a reaction changes the timer for, if its
// handler may change it.
func (g Granted) TimerCause(n *v.TimerName, r *v.TimerReaction) (*TimerCause, error) {
	h, err := g.handler(r.GetProcessingId())
	if err != nil {
		return nil, err
	}
	kind, owner := v.TimerName_KIND_REACTOR, g.Subscriber
	if h != nil {
		kind, owner = v.TimerName_KIND_ACTION, h.GetProcessingId()
		if h.GetTimerOwner() != "" {
			owner = h.GetTimerOwner()
		}
	}
	if n.GetKind() != kind || n.GetOwner() != owner {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the handler does not own the timer")
	}
	if g.Failure.GetVersion() != 0 {
		var f Failure
		if err := Decode(g.Failure, &f); err != nil {
			return nil, err
		}
		if f.skips(r.GetPosition()) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "an operator skipped the event")
		}
	}
	return &TimerCause{Stream: recordStream(g.Event), Version: g.Event.GetVersion(), Position: r.GetPosition()}, nil
}
