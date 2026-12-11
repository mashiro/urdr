package engine

import (
	"slices"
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
	// own are the last events the process appended to each shard, by
	// sequence: what a reactor passes without a round when its handlers
	// take none of them.
	own map[int16]*ownEvents
}

// ownKept is how many of a shard's events the process keeps the stream type
// and the case of.
const ownKept = 128

// ownEvents are the events the process appended to a shard last, in a ring
// by sequence.
type ownEvents struct {
	seq       [ownKept]uint64
	typ, kind [ownKept]string
	// recs are the last of them whole, for a reaction with no read: those
	// whose data is no more than ownData.
	recs [ownWhole]store.Record
}

// ownWhole is how many of a shard's events the process keeps whole, and
// ownData the most data one of them has: 8 MiB for 64 shards at the most.
const (
	ownWhole = 16
	ownData  = 8 << 10
)

// records returns the events the shard has after from and up to to, when
// the process appended every one of them and keeps them whole; nil
// otherwise.
func (h *heads) records(shard int16, from, to uint64) []store.Record {
	if from == 0 || to <= from || to-from > ownWhole {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	own := h.own[shard]
	if own == nil {
		return nil
	}
	out := make([]store.Record, 0, to-from)
	for seq := from + 1; seq <= to; seq++ {
		r := own.recs[seq%ownWhole]
		if r.Seq != seq {
			return nil
		}
		out = append(out, r)
	}
	return out
}

// keep records the stream type and the case of an event the process
// appended. The caller holds the lock.
func (h *heads) keep(r store.Record) {
	if h.own == nil {
		h.own = map[int16]*ownEvents{}
	}
	own := h.own[r.Shard]
	if own == nil {
		own = &ownEvents{}
		h.own[r.Shard] = own
	}
	i := r.Seq % ownKept
	own.seq[i], own.typ[i], own.kind[i] = r.Seq, r.Stream.Type, r.Case
	if len(r.Data) <= ownData && !r.StoredAt.IsZero() {
		// Without the message the command made: a reaction decodes its own,
		// as it does of a record it read.
		r.Decoded = nil
		own.recs[r.Seq%ownWhole] = r
	} else {
		own.recs[r.Seq%ownWhole] = store.Record{}
	}
}

// Passed are the events a reactor passes without a reaction: of a stream
// type it has, the cases listed, and every event of other stream types. An
// event whose case is not listed, one the application no longer knows
// among them, is the reactor's to react to. A nil Passed is no event.
type Passed map[string][]string

// passes reports whether the process appended every event the shard has
// after from and up to to, and passed lists them all. It does not for a
// shard the follower has no position on.
func (h *heads) passes(shard int16, from, to uint64, passed Passed) bool {
	if passed == nil || from == 0 || to <= from || to-from > ownKept {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	own := h.own[shard]
	if own == nil {
		return false
	}
	for seq := from + 1; seq <= to; seq++ {
		i := seq % ownKept
		if own.seq[i] != seq {
			return false
		}
		if cases, has := passed[own.typ[i]]; has && !slices.Contains(cases, own.kind[i]) {
			return false
		}
	}
	return true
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
		e.heads.keep(r)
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
