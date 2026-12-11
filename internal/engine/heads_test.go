package engine

import (
	"testing"
	"time"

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

// A process has the events it appended whole for a reaction with no read:
// the last few of a shard, when it appended every one after the position
// and none is large or without the store's time.
func TestHeadsGiveTheEventsAProcessAppended(t *testing.T) {
	t.Parallel()
	h := &heads{}
	at := time.Now()
	keep := func(seq uint64, data []byte, storedAt time.Time) {
		h.keep(store.Record{Shard: 3, Seq: seq, Stream: store.StreamRef{Type: "account", ID: "a"}, Case: "deposited", Data: data, StoredAt: storedAt})
	}
	keep(1, []byte("a"), at)
	keep(2, []byte("b"), at)
	// Another process appended 3.
	keep(4, []byte("d"), at)
	keep(5, make([]byte, ownData+1), at)
	keep(6, []byte("f"), time.Time{})
	keep(7, []byte("g"), at)
	for _, c := range []struct {
		name     string
		shard    int16
		from, to uint64
		want     int
	}{
		{"the events after the position", 3, 1, 2, 1},
		{"no event", 3, 2, 2, 0},
		{"a shard the reactor has no position on", 3, 0, 2, 0},
		{"an event of another process among them", 3, 2, 4, 0},
		{"after the event of another process", 3, 3, 4, 1},
		{"a large event", 3, 4, 5, 0},
		{"an event without the store's time", 3, 5, 6, 0},
		{"a shard the process appended nothing to", 4, 1, 2, 0},
	} {
		got := h.records(c.shard, c.from, c.to)
		if len(got) != c.want {
			t.Errorf("%s: %d records, want %d", c.name, len(got), c.want)
		}
		for i, r := range got {
			if r.Seq != c.from+uint64(i)+1 {
				t.Errorf("%s: record %d is of %d", c.name, i, r.Seq)
			}
		}
	}
	for seq := uint64(8); seq <= 7+ownWhole; seq++ {
		keep(seq, []byte("x"), at)
	}
	if got := h.records(3, 6, 7); got != nil {
		t.Errorf("an event the process no longer keeps whole: %d records, want none", len(got))
	}
	if got := h.records(3, 7, 7+ownWhole); len(got) != ownWhole {
		t.Errorf("the events kept whole: %d records, want %d", len(got), ownWhole)
	}
	if got := h.records(3, 6, 7+ownWhole); got != nil {
		t.Errorf("more events than the process keeps whole: %d records, want none", len(got))
	}
}
