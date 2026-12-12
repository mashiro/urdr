package engine

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

func TestCommandAppendUsesPostDecisionVersions(t *testing.T) {
	t.Parallel()
	refs := []store.StreamRef{{Type: "cart", ID: "a"}, {Type: "cart", ID: "b"}}
	check := func(versions []uint64) {
		t.Helper()
		if len(versions) != 2 || versions[0] != 5 || versions[1] != 9 {
			t.Errorf("versions = %v, want [5 9]", versions)
		}
	}
	var inline []uint64
	c := Command[int]{Streams: refs, Key: "move"}
	c.BuildInline = func(_ []store.StreamRef, after []uint64, _ [][]store.NewEvent, _ int) ([]store.UniqueOp, []store.ViewMutation, error) {
		inline = after
		return nil, nil, nil
	}
	before := []uint64{3, 9}
	a, after, err := c.buildAppend(0, before, [][]store.NewEvent{{{}, {}}, nil}, 1)
	if err != nil {
		t.Fatal(err)
	}
	check(inline)
	check(after)
	if a.Writes[0].Expected != 3 || a.Writes[1].Expected != 9 || before[0] != 3 {
		t.Fatalf("writes = %+v, before = %v", a.Writes, before)
	}
	check([]uint64{a.Outcome.Streams[0].Version, a.Outcome.Streams[1].Version})
}
