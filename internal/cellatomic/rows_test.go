package cellatomic

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Each index of a list has a copy of the row, so that a few large rows make a
// large transaction.
func TestRowsAreLimitedByTheirCopies(t *testing.T) {
	request := func(lists, size int) *v.CommitAtomicRequest {
		d := v.CommitDecisionRequest_builder{Command: "c", CommandId: "1", StreamType: "order", StreamId: "a",
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "placed", EventNumber: 1, Data: []byte{10, 0}}.Build()}}.Build()
		r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}}.Build()
		for l := range lists {
			row := v.RowChange_builder{List: fmt.Sprint("list", l), Data: make([]byte, size)}.Build()
			for i := range MaxIndexes {
				name := "" // The whole list comes first.
				if i > 0 {
					name = fmt.Sprint("index", i)
				}
				row.SetIndexes(append(row.GetIndexes(), name))
				row.SetKeys(append(row.GetKeys(), v.RowKey_builder{Index: name}.Build()))
			}
			r.SetRows(append(r.GetRows(), row))
		}
		return r
	}
	if err := Validate(request(4, MaxRow)); err != nil {
		t.Errorf("4 MiB of copies: %v", err)
	}
	if err := Validate(request(5, MaxRow)); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Errorf("5 MiB of copies: %v, want resource_exhausted", err)
	}
}

// The whole list has every row that an index has.
func TestARowNeedsTheWholeList(t *testing.T) {
	key := func(index string) *v.RowKey { return v.RowKey_builder{Index: index}.Build() }
	for name, tc := range map[string]struct {
		indexes []string
		keys    []*v.RowKey
		valid   bool
	}{
		"a row":            {[]string{"", "email"}, []*v.RowKey{key(""), key("email")}, true},
		"no row":           {[]string{"", "email"}, nil, true},
		"another first":    {[]string{"email", ""}, []*v.RowKey{key(""), key("email")}, false},
		"no whole list":    {[]string{"email"}, []*v.RowKey{key("email")}, false},
		"only in an index": {[]string{"", "email"}, []*v.RowKey{key("email")}, false},
	} {
		err := CheckRow(v.RowChange_builder{List: "orders", Indexes: tc.indexes, Keys: tc.keys}.Build())
		if (err == nil) != tc.valid {
			t.Errorf("%s: %v", name, err)
		}
	}
}
