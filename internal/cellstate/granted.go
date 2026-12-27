package cellstate

import (
	"slices"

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
	// Paused tells whether an operator paused the lane. The holder of a grant
	// may still acknowledge it.
	Paused bool
	// Effects are the sends that the lane waits for.
	Effects PendingEffects
	// Failure is the entry of FailureKey.
	Failure *v.StateEntry
	// Event is nil once it was deleted.
	Event    *v.ClusterRecord
	CatchUps []CatchUp
}

// skipped refuses the work of an event that an operator or WithGiveUpAfter
// skipped. A fresh grant can include it so that the worker passes it.
func (g Granted) skipped(pos string) error {
	if g.Failure.GetVersion() == 0 {
		return nil
	}
	var f Failure
	if err := Decode(g.Failure, &f); err != nil {
		return err
	}
	if f.skips(pos) {
		return connect.NewError(connect.CodeFailedPrecondition, "this event was skipped")
	}
	return nil
}

// handler returns the handler of an Action that takes the event. It is nil for
// a relay, which has no contract.
func (g Granted) handler(processingID string) (*v.GroupHandler, error) {
	if g.Event == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the triggering event was deleted")
	}
	if len(g.CatchUps) > 0 && !slices.ContainsFunc(g.CatchUps, func(c CatchUp) bool {
		return c.Stream == recordStream(g.Event) && c.From <= g.Event.GetVersion() && g.Event.GetVersion() <= c.Through
	}) {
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

// CheckEffect allows a step or tracked send only to the handler that it names, for an
// event that was not skipped, while the lane runs.
func (g Granted) CheckEffect(r *v.RecordEffectRequest) error {
	if g.Paused {
		return connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	id := r.GetSend().GetProcessingId()
	if r.HasStep() {
		id = r.GetStep().GetProcessingId()
	}
	h, err := g.handler(id)
	if err != nil {
		return err
	}
	if h == nil {
		return connect.NewError(connect.CodeFailedPrecondition, "a step or tracked send requires an Action")
	}
	return g.skipped(ActionPosition(r))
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
	if err := g.skipped(r.GetPosition()); err != nil {
		return nil, err
	}
	return &TimerCause{Stream: recordStream(g.Event), Version: g.Event.GetVersion(), Position: r.GetPosition()}, nil
}
