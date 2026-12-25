package cellstate

import (
	"slices"
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Another process with a clock that is ahead has recorded the stage before.
func TestAStageComesAfterTheOneBefore(t *testing.T) {
	ahead := time.Now().UTC().Add(time.Hour)
	last := Request{Kind: RequestGroupHandover, Operation: "op", Name: "orders", Stage: "cut", RequestedAt: ahead, ID: requestID(ahead, 0)}
	changes, err := StageAudits(entries(last.records()[2:]), Request{Kind: RequestGroupHandover, Operation: "op", Stage: "freezing"}, "orders", "stock")
	if err != nil {
		t.Fatal(err)
	}
	ids := []uint64{last.ID}
	for _, e := range entries(changes) {
		var r Request
		if err := Decode(e, &r); err != nil {
			t.Fatal(err)
		}
		if e.GetKey() == r.key() {
			ids = append(ids, r.ID)
		}
	}
	if len(ids) != 3 || !slices.IsSorted(ids) || len(slices.Compact(ids)) != 3 {
		t.Fatal("the entries have the IDs", ids)
	}
}

func entries(changes []*v.StateChange) []*v.StateEntry {
	out := make([]*v.StateEntry, len(changes))
	for i, c := range changes {
		out[i] = v.StateEntry_builder{Key: c.GetKey(), Value: c.GetValue(), Version: 1}.Build()
	}
	return out
}
