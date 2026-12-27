package cellstate

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// TestOperatorSkipsCountOnlyWhatIsResolved has the skips that an accepted
// acknowledgement leaves unresolved. Another one passes them later.
func TestOperatorSkipsCountOnlyWhatIsResolved(t *testing.T) {
	event := func(stream string, version uint64) *v.ClusterRecord {
		return v.ClusterRecord_builder{Position: fmt.Sprint(stream, version), StreamType: "order", StreamId: stream, Version: version}.Build()
	}
	read := func(records ...*v.ClusterRecord) func(string) (*v.ClusterRecord, error) {
		return func(pos string) (*v.ClusterRecord, error) {
			for _, r := range records {
				if r.GetPosition() == pos {
					return r, nil
				}
			}
			if pos == "deleted" {
				return nil, nil
			}
			return nil, connect.NewError(connect.CodeInvalidArgument, "outside")
		}
	}
	grant := read(event("a", 4), event("a", 5), event("a", 6), event("b", 1))
	a := &CatchUp{Stream: store.StreamRef{Type: "order", ID: "a"}, From: 4, Through: 6}
	park := func(positions ...string) *v.AckRequest {
		var out v.AckRequest_builder
		for _, pos := range positions {
			out.Park = append(out.Park, v.ParkedEvent_builder{Position: pos}.Build())
		}
		return out.Build()
	}
	for name, tc := range map[string]struct {
		marks, automatic []string
		catchUp          *CatchUp
		ack              *v.AckRequest
		want             uint64
	}{
		"shard":                          {marks: []string{"a5", "b1"}, automatic: []string{"a4"}, ack: park(), want: 2},
		"beyond the acknowledgement":     {marks: []string{"a5", "c1"}, ack: park(), want: 1},
		"deleted":                        {marks: []string{"deleted"}, ack: park()},
		"parked itself":                  {marks: []string{"a5", "b1"}, ack: park("a5"), want: 1},
		"held behind a parked event":     {marks: []string{"a5", "b1"}, ack: park("a4"), want: 1},
		"retry":                          {marks: []string{"a5"}, catchUp: a, ack: park(), want: 1},
		"retry up to an event":           {marks: []string{"a4", "a6"}, catchUp: a, ack: v.AckRequest_builder{ThroughPosition: "a5"}.Build(), want: 1},
		"retry that parks a later event": {marks: []string{"a4", "a6"}, catchUp: a, ack: park("a5"), want: 1},
		// The entry stays as it is, and the stream comes again from its start.
		"retry that parks a skipped event": {marks: []string{"a4", "a5"}, catchUp: a, ack: park("a5")},
	} {
		t.Run(name, func(t *testing.T) {
			f := Failure{Stream: a.Stream, Next: 4, Position: "a4", Skipped: append(tc.automatic, tc.marks...), ByOperator: tc.marks}
			current := v.StateEntry_builder{Version: 1, Value: Put("k", f, Any).GetValue()}.Build()
			s := Settlement{Name: "s", Moved: tc.catchUp == nil, Request: tc.ack, Read: grant}
			if tc.catchUp != nil {
				s.CatchUps = []CatchUp{*tc.catchUp}
			}
			s.Current = map[string]*v.StateEntry{s.Keys()[0]: current}
			got, err := s.OperatorSkips()
			if err != nil || got != tc.want {
				t.Fatalf("%d, %v; want %d", got, err, tc.want)
			}
		})
	}
}
