package emission

import (
	"slices"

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

// HasType tells whether the contract has a stream type.
func HasType(c *v.EmissionContract, streamType string) bool { return find(c, streamType) != nil }

// Case returns an event case of the contract, or nil.
func Case(c *v.EmissionContract, streamType string, number int32) *v.EmissionCase {
	return caseOf(find(c, streamType), number)
}

// Unseen returns the cases that a release with only the known cases cannot see.
func Unseen(c *v.EmissionContract, streamType string, known []int32) []*v.EmissionCase {
	var out []*v.EmissionCase
	for _, k := range find(c, streamType).GetCases() {
		if !slices.Contains(known, k.GetNumber()) {
			out = append(out, k)
		}
	}
	return out
}
