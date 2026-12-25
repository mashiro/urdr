package foundationdb

import (
	"encoding/binary"
	"hash/maphash"
	"sync"

	"github.com/mashiro/urdr/store"
)

// decisionIndex can rule out a command only when it witnessed every
// committed outcome up to the count read from the durable head. A
// fingerprint collision sends the caller back to the full FDB key.
type decisionIndex struct {
	mu          sync.Mutex
	seed        maphash.Seed
	streams     map[store.StreamRef]*knownDecisions
	size, limit int
}

type knownDecisions struct {
	count uint64
	ids   map[uint64]struct{}
}

func newDecisionIndex(limit int) *decisionIndex {
	return &decisionIndex{seed: maphash.MakeSeed(), streams: make(map[store.StreamRef]*knownDecisions), limit: limit}
}

func (d *decisionIndex) absent(ref store.StreamRef, command string, count uint64) bool {
	return count == 0 || d.absentThrough(ref, command) == count
}

// absentThrough returns the complete prefix that excludes command.
// Zero means unknown. A caller must match a positive prefix against
// the conflict-tracked durable count before omitting a read.
func (d *decisionIndex) absentThrough(ref store.StreamRef, command string) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.streams[ref]
	if k == nil {
		return 0
	}
	fp := maphash.String(d.seed, command)
	if _, ok := k.ids[fp]; ok {
		return 0
	}
	return k.count
}

func (d *decisionIndex) confirm(ref store.StreamRef, command string, count uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.streams[ref]
	if d.size >= d.limit {
		clear(d.streams)
		d.size = 0
		k = nil
	}
	if k == nil {
		if count != 1 {
			return
		}
		k = &knownDecisions{ids: make(map[uint64]struct{})}
		d.streams[ref] = k
	}
	if k.count+1 != count {
		return
	}
	k.ids[maphash.String(d.seed, command)] = struct{}{}
	k.count = count
	d.size++
}

// splitHead removes the decision count only from a live head. Sealed
// directory entries never include it. A missing head is a new stream.
func (g *gateway) splitHead(raw []byte) ([]byte, uint64, error) {
	_, raw = markOf(raw)
	if g.index == nil || raw == nil {
		return raw, 0, nil
	}
	if len(raw) <= 8 {
		// The reserved count prevents the index from excluding an
		// existing outcome after the head lost its decision count.
		if string(raw) == deletedHead {
			return raw, ^uint64(0), nil
		}
		return nil, 0, gap()
	}
	data := raw[: len(raw)-8 : len(raw)-8]
	count := binary.BigEndian.Uint64(raw[len(data):])
	if count == 0 || count == ^uint64(0) {
		return nil, 0, gap()
	}
	return data, count, nil
}
