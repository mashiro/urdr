package engine

import (
	"sync"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// heads is what the process knows of where the shards' logs end: the events
// it appended itself, and the heads the store had seen when it told of
// events appended elsewhere. A reactor compares them with where it last
// caught up, instead of reading its positions each time it is woken.
type heads struct {
	mu  sync.Mutex
	seq map[int16]uint64
	// unseen counts the notices of events that came while the store had
	// seen no heads: after one, the heads may be behind, and a reactor
	// reads its positions.
	unseen uint64
}

// raise records that the shard's log reaches seq, and reports whether that
// is news.
func (h *heads) raise(shard int16, seq uint64) bool {
	if h.seq == nil {
		h.seq = map[int16]uint64{}
	}
	if seq <= h.seq[shard] {
		return false
	}
	h.seq[shard] = seq
	return true
}

// at returns the known heads of the shards and how many notices found no
// heads seen.
func (h *heads) at(shards []int16) (map[int16]uint64, uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[int16]uint64, len(shards))
	for _, sh := range shards {
		out[sh] = h.seq[sh]
	}
	return out, h.unseen
}

// appended records the events this process appended and wakes the reactors.
func (e *Engine) appended(records []store.Record) {
	if len(records) == 0 {
		return
	}
	e.heads.mu.Lock()
	for _, r := range records {
		e.heads.raise(r.Shard, r.Seq)
	}
	e.heads.mu.Unlock()
	e.lagged.tell(coord.NoticeEvents)
}

// sawHeads takes the heads the store had seen when it told of events, and
// wakes the reactors when a log grew or the store had seen none. A notice of
// the process's own events finds nothing new: appended raised their heads.
func (e *Engine) sawHeads(n coord.Notice) {
	seen := e.Store.SeenHeads()
	h := &e.heads
	h.mu.Lock()
	grew := seen == nil
	if grew {
		h.unseen++
	}
	for shard, seq := range seen {
		if h.raise(int16(shard), seq) {
			grew = true
		}
	}
	h.mu.Unlock()
	if grew {
		e.lagged.tell(n)
	}
}
