package emission

import (
	"slices"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// A release that does not know an event case must not decide without the event. In
// the history of a stream it finds the event. Rows of a list do not tell of it, so
// the contract says whether a case was ever stored.

func caseOf(t *v.EmissionType, number int32) *v.EmissionCase {
	for _, c := range t.GetCases() {
		if c.GetNumber() == number {
			return c
		}
	}
	return nil
}

// marked returns declared with what the active type says of its cases. The ones
// that come later than the stream type are unused. A release may count on it that a
// case can be ignored, so that stays.
func marked(active, declared *v.EmissionType) *v.EmissionType {
	t := proto.CloneOf(declared)
	if active == nil {
		return t
	}
	for _, c := range t.GetCases() {
		a := caseOf(active, c.GetNumber())
		c.SetUnused(a == nil || a.GetUnused())
		c.SetIgnorable(c.GetIgnorable() || a.GetIgnorable() && a.GetName() == c.GetName())
	}
	return t
}

// use records that commands store the cases from now on. It is an error if the
// release that declared cannot store them under c, because the record is for good and
// binds the other releases.
func use(state *v.EmissionState, c, declared *v.EmissionContract, stored []*v.StoredCases) error {
	if len(stored) == 0 {
		return nil
	}
	decisions := make([]*v.CommitDecisionRequest, len(stored))
	for i, s := range stored {
		typ := s.GetStreamType()
		var events []*v.DecidedEvent
		for _, n := range s.GetNumbers() {
			k := caseOf(find(c, typ), n)
			if k == nil {
				return Refused("the emission contract of the stream type %q has no event case with the number %d", typ, n)
			}
			k.SetUnused(false)
			events = append(events, v.DecidedEvent_builder{EventNumber: n, EventCase: k.GetName()}.Build())
		}
		permit := v.EmissionPermit_builder{Version: state.GetVersion()}.Build()
		if t := find(declared, typ); t != nil {
			permit.SetRules(Rules(t))
		}
		decisions[i] = v.CommitDecisionRequest_builder{StreamType: typ, Events: events, Emission: permit}.Build()
	}
	rules := Compile(state, c)
	for _, d := range decisions {
		if err := rules.CheckDecision("", d); err != nil {
			return err
		}
	}
	return nil
}

// Unused returns the events of the decisions that the contract has as unused.
func Unused(c *v.EmissionContract, decisions []*v.CommitDecisionRequest) []*v.StoredCases {
	var out []*v.StoredCases
	for _, d := range decisions {
		var numbers []int32
		for _, e := range d.GetEvents() {
			if n := e.GetEventNumber(); caseOf(find(c, d.GetStreamType()), n).GetUnused() && !slices.Contains(numbers, n) {
				numbers = append(numbers, n)
			}
		}
		if len(numbers) > 0 {
			out = append(out, v.StoredCases_builder{StreamType: d.GetStreamType(), Numbers: numbers}.Build())
		}
	}
	return out
}

// HasType tells whether the contract has a stream type.
func HasType(c *v.EmissionContract, streamType string) bool { return find(c, streamType) != nil }

// Case returns an event case of the contract, or nil.
func Case(c *v.EmissionContract, streamType string, number int32) *v.EmissionCase {
	return caseOf(find(c, streamType), number)
}

// Unseen returns the stored cases that matter and that a release with only the known
// cases cannot see.
func Unseen(c *v.EmissionContract, streamType string, known []int32) []*v.EmissionCase {
	var out []*v.EmissionCase
	for _, k := range find(c, streamType).GetCases() {
		if !k.GetUnused() && !k.GetIgnorable() && !slices.Contains(known, k.GetNumber()) {
			out = append(out, k)
		}
	}
	return out
}

// Ignored returns the numbers of the stored cases that a release may ignore, in their
// order.
func Ignored(c *v.EmissionContract, streamType string) []int32 {
	var out []int32
	for _, k := range find(c, streamType).GetCases() {
		if k.GetIgnorable() && !k.GetUnused() {
			out = append(out, k.GetNumber())
		}
	}
	slices.Sort(out)
	return out
}

// NewMark tells whether declared lets releases ignore a case and the active contract
// does not say so yet.
func NewMark(active, declared *v.EmissionContract) bool {
	for _, t := range declared.GetTypes() {
		for _, c := range t.GetCases() {
			if a := Case(active, t.GetStreamType(), c.GetNumber()); a != nil && c.GetIgnorable() && !a.GetIgnorable() {
				return true
			}
		}
	}
	return false
}
