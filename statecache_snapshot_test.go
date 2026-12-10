package urdr

import (
	"testing"

	"github.com/mashiro/urdr/store"
)

// A snapshot stored at a version takes the place of the kept events up to
// it, so that what is kept of a stream does not grow with the stream.
func TestTheStateCacheKeepsASnapshotAndTheEventsAfterIt(t *testing.T) {
	t.Parallel()
	c := newStateCache(1 << 20)
	ref := store.StreamRef{Type: "account", ID: "1"}
	record := func(version uint64) store.Record {
		return store.Record{Stream: ref, Version: version, Data: []byte{byte(version)}}
	}
	c.put(ref, cachedState{}, false)
	c.appended(ref, []store.Record{record(1), record(2), record(3)})

	c.snapshotted(ref, 2, []byte("at 2"))
	kept, _, ok := c.get(ref)
	if !ok || kept.base != 2 || string(kept.snapshot) != "at 2" || len(kept.events) != 1 || kept.events[0].data[0] != 3 || kept.version() != 3 {
		t.Fatalf("kept after a snapshot at 2 = %+v, %v; want the snapshot and event 3", kept, ok)
	}
	c.appended(ref, []store.Record{record(4)})
	if kept, _, _ := c.get(ref); kept.version() != 4 || len(kept.events) != 2 {
		t.Fatalf("kept after event 4 = %+v, want the snapshot at 2 and events 3 and 4", kept)
	}
	// A snapshot the kept state does not reach, or is already past, changes
	// nothing.
	c.snapshotted(ref, 9, []byte("at 9"))
	c.snapshotted(ref, 1, []byte("at 1"))
	if kept, _, _ := c.get(ref); kept.base != 2 || kept.version() != 4 {
		t.Fatalf("kept after snapshots out of its range = %+v, want it unchanged", kept)
	}
	// Events that do not follow what is kept drop it.
	c.appended(ref, []store.Record{record(7)})
	if _, _, ok := c.get(ref); ok {
		t.Fatal("the stream is kept after events that do not follow it")
	}
}
