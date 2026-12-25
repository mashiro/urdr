package cellstate

import (
	"encoding/json"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/store"
)

// A fixed send has no record before it is sent. The contract of the Action
// names its destinations, and the event determines the requests, so anybody can
// make the same commands again. What the Cell knows instead is how far it has
// delivered. Until the handler passes a delivered event, only a settlement shows
// that the outcome of every send of that event is known.

// SettledPrefix groups the settlements of fixed sends.
const SettledPrefix = "settled/"

// SettledKey names the settlement of one handler for one event.
func SettledKey(position, processingID string) string {
	return SettledPrefix + Component(position) + "/" + Component(processingID)
}

// settlement holds the keys of all sends of the handler for the event, sorted.
type settlement struct{ Sends []string }

// MaxUnsettled is how many delivered events of one stream a deletion checks.
const MaxUnsettled = 1024

// HasFixedSends reports whether a contract names a destination of fixed sends.
func HasFixedSends(g *v.GroupContract) bool {
	return slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool { return len(h.GetFixedSends()) > 0 })
}

// takesFixed reports whether a handler with fixed sends can get a stored event.
// A conversion can turn any case into one of the handler.
func takesFixed(h *v.GroupHandler, streamType, eventCase string) bool {
	return len(h.GetFixedSends()) > 0 && h.GetStreamType() == streamType && (h.GetConversion() != "" || slices.Contains(h.GetCases(), eventCase))
}

// FixedHandlers returns the handlers with fixed sends that can get a stored
// event.
func FixedHandlers(g *v.GroupContract, streamType, eventCase string) []*v.GroupHandler {
	var out []*v.GroupHandler
	for _, h := range g.GetHandlers() {
		if takesFixed(h, streamType, eventCase) {
			out = append(out, h)
		}
	}
	return out
}

// checkFixed returns what is wrong with the destinations of a handler.
func checkFixed(g *v.GroupContract, h *v.GroupHandler) string {
	last := ""
	for _, d := range h.GetFixedSends() {
		switch {
		case g.GetView():
			return "sends commands, which only an Action can"
		case !cellatomic.ValidName(d.GetName()) || d.GetProcedure() == "" || d.GetSource() == "" || d.GetEpoch() == "" || d.GetOperation() == "" || d.GetTargetRules() == "":
			return "has an incomplete destination"
		case d.GetName() <= last:
			return "repeats a destination, or does not sort them"
		}
		last = d.GetName()
	}
	return ""
}

func fixedDestinations(h *v.GroupHandler) []string {
	var out []string
	for _, d := range h.GetFixedSends() {
		out = append(out, strings.Join([]string{d.GetName(), d.GetProcedure(), d.GetSource(), d.GetEpoch(), d.GetOperation(), d.GetTargetRules()}, " "))
	}
	return out
}

// SameFixedSends reports whether two handlers have the same destinations.
func SameFixedSends(a, b *v.GroupHandler) bool {
	return slices.EqualFunc(a.GetFixedSends(), b.GetFixedSends(), func(a, b *v.FixedDestination) bool { return proto.Equal(a, b) })
}

// CheckFixedSends validates a report before the adapter looks up who may make
// it.
func CheckFixedSends(r *v.RecordFixedSendsRequest) error {
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid report of fixed sends")
	if !cellatomic.ValidName(r.GetSubscriber()) || r.GetSourceEpoch() == "" || r.GetPosition() == "" || !cellatomic.ValidName(r.GetProcessingId()) || !r.HasAuthority() ||
		r.HasGrantId() && (r.GetGrantId() == "" || len(r.GetGrantId()) > 8192) {
		return invalid
	}
	seen := map[string]bool{}
	for _, s := range r.GetSends() {
		send := s.GetSend()
		if send.GetPosition() != r.GetPosition() || send.GetProcessingId() != r.GetProcessingId() || !validSend(send) ||
			!decision.Matches(s.GetDecision(), send.GetResend()) || seen[EffectKey(send)] {
			return invalid
		}
		seen[EffectKey(send)] = true
	}
	if proto.Size(r) > 2<<20 {
		return connect.NewError(connect.CodeResourceExhausted, "the fixed sends of an event exceed 2 MiB")
	}
	return nil
}

// FixedKeys are the entries that RecordFixedSends takes.
func FixedKeys(r *v.RecordFixedSendsRequest) []string {
	keys := []string{SettledKey(r.GetPosition(), r.GetProcessingId())}
	for _, s := range r.GetSends() {
		keys = append(keys, EffectKey(s.GetSend()))
	}
	return keys
}

// fixedHandler returns the handler that a report is about, if it may have sent
// all of the commands.
func (g Granted) fixedHandler(r *v.RecordFixedSendsRequest) error {
	h, err := g.handler(r.GetProcessingId())
	if err != nil {
		return err
	}
	if h == nil || !takesFixed(h, g.Event.GetStreamType(), g.Event.GetEvent().GetEventCase()) {
		return connect.NewError(connect.CodeFailedPrecondition, "the handler has no fixed sends for this event")
	}
	for _, s := range r.GetSends() {
		send, fixed := s.GetSend(), s.GetSend().GetResend()
		d := v.FixedDestination_builder{Name: send.GetDestination(), Procedure: send.GetProcedure(), Source: fixed.GetSource(), Epoch: fixed.GetEpoch(), Operation: fixed.GetOperation(), TargetRules: fixed.GetTargetRules()}.Build()
		if fixed.HasDecideBefore() || !slices.ContainsFunc(h.GetFixedSends(), func(known *v.FixedDestination) bool { return proto.Equal(known, d) }) {
			return connect.NewError(connect.CodeFailedPrecondition, "the contract of the Action does not name this destination")
		}
	}
	return nil
}

// CheckFixed allows a report only to the handler that it names, for an event
// that was not skipped. A pause does not refuse it, like an acknowledgement.
func (g Granted) CheckFixed(r *v.RecordFixedSendsRequest) error {
	if err := g.fixedHandler(r); err != nil {
		return err
	}
	return g.skipped(r.GetPosition())
}

// Reconciled is what a Cell read, in one transaction, about an event for which
// an operator reports the sends.
type Reconciled struct {
	// Granted has no Paused, Effects, Failure and CatchUp here.
	Granted
	// Control has the entries of SubscriberKeys and Restored tells whether
	// the Cell was ever restored.
	Control  []*v.StateEntry
	Restored bool
	// Busy tells that a grant has not ended.
	Busy bool
	// Passed tells whether the event is at or before the checkpoint, and Parked
	// is the entry of its stream then.
	Passed bool
	Parked *v.StateEntry
}

// CheckOperator allows the report while nobody can work on the event, and only
// if a worker can have got it.
func (c Reconciled) CheckOperator(r *v.RecordFixedSendsRequest) error {
	by := r.GetOperator()
	state, err := Snapshot(nil, c.Control[0], c.Restored)
	if err != nil {
		return err
	}
	if !state.GetPaused() {
		return connect.NewError(connect.CodeFailedPrecondition, "pause the Action before you reconcile its sends")
	}
	if state.GetGeneration() != by.GetGeneration() {
		return connect.NewError(connect.CodeAborted, "subscriber generation changed")
	}
	if by.GetContractId() == "" || by.GetContractId() != c.ContractID {
		return incompatible("subscriber %q has a different contract", c.Subscriber)
	}
	if c.Busy {
		return connect.NewError(connect.CodeFailedPrecondition, "a worker still has a grant: wait until it ends")
	}
	c.Contract = c.Control[1]
	if err := c.fixedHandler(r); err != nil {
		return err
	}
	if !c.Passed {
		return nil
	}
	if c.Parked.GetVersion() != 0 {
		parks, err := ReadParks([]*v.StateEntry{c.Parked})
		if err != nil {
			return err
		}
		if parks.Unread(c.Event) {
			return nil
		}
	}
	return connect.NewError(connect.CodeFailedPrecondition, "the Action has passed this event")
}

// RecordFixedSends returns the entries to write on the shard. It never replaces
// a request, a decision or a settlement.
func RecordFixedSends(shard int, current map[string]*v.StateEntry, r *v.RecordFixedSendsRequest) ([]*v.StateEntry, error) {
	var out []*v.StateEntry
	all := settlement{Sends: []string{}}
	for _, s := range r.GetSends() {
		key := EffectKey(s.GetSend())
		all.Sends = append(all.Sends, key[len(EffectPrefix):])
		old, err := ReadEffect(orAbsent(current[key], key))
		if err != nil {
			return nil, err
		}
		if old != nil {
			if !proto.Equal(old.GetSend(), s.GetSend()) || !proto.Equal(old.GetDecision(), s.GetDecision()) {
				return nil, connect.NewError(connect.CodeFailedPrecondition, "the send already has another request, destination or decision")
			}
			continue
		}
		data, err := proto.Marshal(v.EffectRecord_builder{Send: s.GetSend(), Decision: s.GetDecision()}.Build())
		if err != nil {
			return nil, err
		}
		out = append(out, v.StateEntry_builder{Key: key, Version: 1, Value: data}.Build())
	}
	key := SettledKey(r.GetPosition(), r.GetProcessingId())
	slices.Sort(all.Sends)
	if current[key].GetVersion() != 0 {
		var old settlement
		if err := Decode(current[key], &old); err != nil {
			return nil, err
		}
		for _, id := range all.Sends {
			if !slices.Contains(old.Sends, id) {
				return nil, otherSends()
			}
		}
		if r.GetComplete() && len(old.Sends) != len(all.Sends) {
			return nil, otherSends()
		}
	} else if r.GetComplete() {
		data, err := json.Marshal(all)
		if err != nil {
			return nil, err
		}
		out = append(out, v.StateEntry_builder{Key: key, Version: 1, Value: data}.Build())
	}
	if r.HasOperator() && len(out) > 0 {
		changes := audit(shard, Request{Kind: RequestReconcileFixedSends, Name: r.GetSubscriber(), Position: r.GetPosition(), Actor: r.GetOperator().GetActor()})
		for _, change := range changes {
			out = append(out, v.StateEntry_builder{Key: change.GetKey(), Version: 1, Value: change.GetValue()}.Build())
		}
	}
	return out, nil
}

func orAbsent(e *v.StateEntry, key string) *v.StateEntry {
	if e == nil {
		return v.StateEntry_builder{Key: key}.Build()
	}
	return e
}

func otherSends() error {
	return connect.NewError(connect.CodeFailedPrecondition, "the handler made other sends for this event before: its function must depend on the event and the decisions only")
}

// FixedContract returns the contract of a subscriber if the stream type can
// have events with fixed sends, and else nil.
func FixedContract(name string, stored *v.StateEntry, streamType string) (*v.GroupContract, error) {
	g, err := readContract(name, stored)
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool {
		return len(h.GetFixedSends()) > 0 && h.GetStreamType() == streamType
	}) {
		return nil, nil
	}
	return g, nil
}

// EventRef is what the protection of fixed sends needs to know of an event.
type EventRef struct{ Position, Case string }

// Settlements returns the keys that have to be there before the events of a
// stream that were delivered and not passed can go. There can be no more of
// them than MaxUnsettled.
func Settlements(g *v.GroupContract, ref store.StreamRef, events []EventRef) ([]string, error) {
	if len(events) > MaxUnsettled {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "more than %d events of the stream may have been sent: let the Action handle them first", MaxUnsettled)
	}
	var keys []string
	for _, e := range events {
		for _, h := range FixedHandlers(g, ref.Type, e.Case) {
			keys = append(keys, SettledKey(e.Position, h.GetProcessingId()))
		}
	}
	return keys, nil
}

// Unsettled refuses to give up an event whose sends may be unknown.
func Unsettled() error {
	return connect.NewError(connect.CodeFailedPrecondition, "the event was delivered and its fixed sends are not settled: reconcile them first")
}
