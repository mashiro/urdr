package engine

import (
	"context"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// heads is what the process knows of where the shards' logs end: the events
// it appended itself, and what it read when the store told of events
// appended elsewhere. A reactor compares them with where it last caught up,
// instead of reading its positions each time it is woken.
type heads struct {
	mu  sync.Mutex
	seq map[int16]uint64
	// unread counts the reads that failed: after one, the heads may be
	// behind, and a reactor reads its positions.
	unread uint64
	// reading is set while a read runs, and again when a notice came during
	// it: the read may not have seen what the notice was about.
	reading, again bool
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

// at returns the known heads of the shards and how many reads failed.
func (h *heads) at(shards []int16) (map[int16]uint64, uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[int16]uint64, len(shards))
	for _, sh := range shards {
		out[sh] = h.seq[sh]
	}
	return out, h.unread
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

// readHeads reads the shards' heads after a notice of events appended
// elsewhere, and wakes the reactors when a log grew or the read failed. One
// read runs at a time; a notice during it is answered by one more.
func (e *Engine) readHeads(ctx context.Context, n coord.Notice) {
	// A reactor reads its positions when it begins: without one running,
	// nothing asks for the heads.
	if e.reactors.Load() == 0 {
		return
	}
	h := &e.heads
	h.mu.Lock()
	if h.reading {
		h.again = true
		h.mu.Unlock()
		return
	}
	h.reading = true
	h.mu.Unlock()
	go func() {
		for {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			seqs, err := e.Store.ShardHeads(rctx)
			cancel()
			h.mu.Lock()
			grew := err != nil
			if err != nil {
				h.unread++
			}
			for shard, seq := range seqs {
				if h.raise(int16(shard), seq) {
					grew = true
				}
			}
			again := h.again && ctx.Err() == nil
			h.again = false
			h.reading = again
			h.mu.Unlock()
			if grew {
				e.lagged.tell(n)
			}
			if !again {
				return
			}
		}
	}()
}
