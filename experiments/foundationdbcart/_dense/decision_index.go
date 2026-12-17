package main

import (
	"container/list"
	"encoding/binary"
	"hash/maphash"
	"sync"
	"sync/atomic"
)

// decisionIndex can rule out a command only when it witnessed every
// committed outcome up to the count read from the durable head. A
// fingerprint collision sends the caller back to the full FDB key.
type decisionIndex struct {
	parallel          bool
	early             atomic.Uint64
	summarize, recent bool
	order             list.List
	mu                sync.Mutex
	seed              maphash.Seed
	streams           map[string]*knownDecisions
	size, limit       int
	skipped           atomic.Uint64
}

type knownDecisions struct {
	bits  *decisionBits
	entry *list.Element
	count uint64
	ids   map[uint64]struct{}
}

func newDecisionIndex(limit int) *decisionIndex {
	return &decisionIndex{seed: maphash.MakeSeed(), streams: make(map[string]*knownDecisions), limit: limit}
}

func (d *decisionIndex) absent(id, command string, count uint64) bool {
	return count == 0 || d.absentThrough(id, command) == count
}

// absentThrough returns the complete prefix that excludes command.
// Zero means unknown. A caller must match a positive prefix against
// the conflict-tracked durable count before omitting a read.
func (d *decisionIndex) absentThrough(id, command string) uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := d.streams[id]
	if k == nil {
		return 0
	}
	fp := maphash.String(d.seed, command)
	if k.bits != nil {
		if k.bits.maybe(fp) {
			return 0
		}
	} else if _, ok := k.ids[fp]; ok {
		return 0
	}
	return k.count
}

func (d *decisionIndex) confirm(id, command string, count uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if k := d.streams[id]; k != nil && k.bits != nil {
		if k.count+1 == count {
			k.bits.add(maphash.String(d.seed, command))
			k.count = count
		}
		return
	}
	k := d.streams[id]
	if d.size >= d.limit {
		if d.recent {
			if k == nil && count != 1 || k != nil && count != k.count+1 {
				return
			}
			old := d.order.Front()
			victim := old.Value.(string)
			d.order.Remove(old)
			d.size -= int(d.streams[victim].count)
			delete(d.streams, victim)
			if victim == id {
				k = nil
			}
		} else {
			clear(d.streams)
			d.size = 0
			k = nil
		}
	}
	if k == nil {
		if count != 1 {
			return
		}
		k = &knownDecisions{ids: make(map[uint64]struct{})}
		d.streams[id] = k
	}
	if k.count+1 != count {
		return
	}
	if d.recent {
		if k.entry == nil {
			k.entry = d.order.PushBack(id)
		} else {
			d.order.MoveToBack(k.entry)
		}
	}
	k.ids[maphash.String(d.seed, command)] = struct{}{}
	k.count = count
	if d.summarize && !d.recent && count == decisionWords {
		k.bits = new(decisionBits)
		for fp := range k.ids {
			k.bits.add(fp)
		}
		k.ids = nil
	}
	d.size++
}

// splitHead removes the decision count only from a live head. Sealed
// directory entries never include it. A missing head is a new stream.
func (g *gateway) splitHead(raw []byte) ([]byte, uint64, error) {
	if g.index == nil || raw == nil {
		return raw, 0, nil
	}
	if len(raw) <= 8 {
		return nil, 0, gap()
	}
	data := raw[: len(raw)-8 : len(raw)-8]
	count := binary.BigEndian.Uint64(raw[len(data):])
	if count == 0 || count == ^uint64(0) {
		return nil, 0, gap()
	}
	return data, count, nil
}

const decisionWords = 512

// decisionBits replaces the first 512 fingerprints without growing the
// budget. Four 15-bit slices select bits in the same 32,768-bit filter.
// Once saturated every query falls back to an exact durable read.
type decisionBits [decisionWords]uint64

func (b *decisionBits) add(fp uint64) {
	for range 4 {
		b[(fp>>6)&511] |= 1 << (fp & 63)
		fp >>= 15
	}
}

func (b *decisionBits) maybe(fp uint64) bool {
	for range 4 {
		if b[(fp>>6)&511]&(1<<(fp&63)) == 0 {
			return false
		}
		fp >>= 15
	}
	return true
}
