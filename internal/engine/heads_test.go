package engine

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

// A reactor passes the events after its position without a round only when
// the process appended every one of them and the reactor takes none.
func TestHeadsTellTheEventsAReactorPasses(t *testing.T) {
	t.Parallel()
	h := &heads{}
	keep := func(seq uint64, typ, kind string) {
		h.keep(store.Record{Shard: 3, Seq: seq, Stream: store.StreamRef{Type: typ}, Case: kind})
	}
	keep(1, "account", "deposited")
	keep(2, "account", "withdrawn")
	keep(3, "order", "placed")
	// Another process appended 4.
	keep(5, "account", "withdrawn")
	passed := Passed{"account": {"withdrawn"}}
	for _, c := range []struct {
		name     string
		shard    int16
		from, to uint64
		passed   Passed
		want     bool
	}{
		{"a case the reactor passes", 3, 1, 2, passed, true},
		{"with an event of a stream type the reactor has no handler of", 3, 1, 3, passed, true},
		{"a case the reactor takes", 3, 1, 5, Passed{"account": {"deposited"}}, false},
		{"a shard the reactor has no position on", 3, 0, 1, Passed{"account": {"withdrawn", "deposited"}}, false},
		{"an event of another process among them", 3, 2, 5, passed, false},
		{"after the event of another process", 3, 4, 5, passed, true},
		{"no event", 3, 2, 2, passed, false},
		{"a shard the process appended nothing to", 4, 1, 2, passed, false},
		{"a reactor that passes nothing", 3, 1, 2, nil, false},
		{"a stream type of which no case is passed", 3, 1, 2, Passed{"account": {}}, false},
	} {
		if got := h.passes(c.shard, c.from, c.to, c.passed); got != c.want {
			t.Errorf("%s: passes = %t, want %t", c.name, got, c.want)
		}
	}
	// The process keeps the last events of a shard: an older one is not
	// taken for the one that has its place.
	for seq := uint64(6); seq <= ownKept+2; seq++ {
		keep(seq, "account", "withdrawn")
	}
	if h.passes(3, 1, 2, passed) {
		t.Error("an event the process no longer keeps is passed")
	}
	if !h.passes(3, 5, ownKept+2, passed) {
		t.Error("the events the process keeps are not passed")
	}
	if h.passes(3, 1, ownKept+2, passed) {
		t.Error("more events than the process keeps are passed")
	}
}
