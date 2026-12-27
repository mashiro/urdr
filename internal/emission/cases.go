package emission

import (
	"slices"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func caseOf(t *v.EmissionType, number int32) *v.EmissionCase {
	for _, c := range t.GetCases() {
		if c.GetNumber() == number {
			return c
		}
	}
	return nil
}

// marked returns declared with what the active type says of its cases. A release may
// count on it that a case can be ignored, so that stays.
func marked(active, declared *v.EmissionType) *v.EmissionType {
	t := proto.CloneOf(declared)
	if active == nil {
		return t
	}
	for _, c := range t.GetCases() {
		a := caseOf(active, c.GetNumber())
		c.SetIgnorable(c.GetIgnorable() || a.GetIgnorable() && a.GetName() == c.GetName())
	}
	return t
}

// HasType tells whether the contract has a stream type.
func HasType(c *v.EmissionContract, streamType string) bool { return find(c, streamType) != nil }

// Case returns an event case of the contract, or nil.
func Case(c *v.EmissionContract, streamType string, number int32) *v.EmissionCase {
	return caseOf(find(c, streamType), number)
}

// Unseen returns the cases that matter and that a release with only the known cases
// cannot see.
func Unseen(c *v.EmissionContract, streamType string, known []int32) []*v.EmissionCase {
	var out []*v.EmissionCase
	for _, k := range find(c, streamType).GetCases() {
		if !k.GetIgnorable() && !slices.Contains(known, k.GetNumber()) {
			out = append(out, k)
		}
	}
	return out
}

// Ignored returns the numbers of the cases that a release may ignore, in their order.
func Ignored(c *v.EmissionContract, streamType string) []int32 {
	var out []int32
	for _, k := range find(c, streamType).GetCases() {
		if k.GetIgnorable() {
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
