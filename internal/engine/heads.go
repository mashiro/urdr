package engine

import (
	"slices"
	"sync"
	"time"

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
	// flying are the appends of the process that are not back yet, by the
	// order they began in, of which begun is the last.
	flying map[uint64]struct{}
	begun  uint64
	// held are the heads the store saw while appends were in flight, which
	// are told once those that began by heldAt are back (saw).
	held   []uint64
	heldAt uint64
}

// begin notes an append of the process that begins, and returns what end
// takes when it is back.
func (h *heads) begin() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.flying == nil {
		h.flying = map[uint64]struct{}{}
	}
	h.begun++
	h.flying[h.begun] = struct{}{}
	return h.begun
}

// end notes that the append is back, with its events recorded or with
// none, and reports whether heads that were held for it are news.
func (h *heads) end(flight uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.flying, flight)
	if h.held == nil {
		return false
	}
	for f := range h.flying {
		if f <= h.heldAt {
			return false
		}
	}
	return h.release(nil)
}

// heldFor is how long heads the store saw are held at the most: longer
// than an append takes to come back once it is committed, and short beside
// the time the store's poll takes to see another process's events.
const heldFor = 20 * time.Millisecond

// holding reports whether heads are held.
func (h *heads) holding() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.held != nil
}

// expire tells the heads held, whatever is in flight, and reports whether
// a log grew: heldFor after they were seen, since the store tells of
// events only when a head moves, and an append may take long to come back.
func (h *heads) expire() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.held == nil {
		return false
	}
	return h.release(nil)
}

// saw takes the heads the store has seen, and reports whether a log grew.
// While an append of the process is in flight, a head that grew is likely
// that append's event, seen before the append is back: a reactor woken
// for it would read what the process is about to know whole. The heads
// are held until the appends in flight are back, and no longer than
// heldFor (expire), so that another process's events wait that long at the
// most. The store's heads only grow, so the last seen stand for all held.
func (h *heads) saw(seen []uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.flying) == 0 {
		return h.release(seen)
	}
	for shard, seq := range seen {
		if seq > h.seq[int16(shard)] {
			// With those held before: the appends in flight now are to be
			// back before they are told.
			h.held, h.heldAt = slices.Clone(seen), h.begun
			return false
		}
	}
	return false
}

// release raises the heads held and those seen, and reports whether a
// log grew. The caller holds the lock.
func (h *heads) release(seen []uint64) bool {
	grew := false
	for _, heads := range [][]uint64{h.held, seen} {
		for shard, seq := range heads {
			if h.raise(int16(shard), seq) {
				grew = true
			}
		}
	}
	h.held = nil
	return grew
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
	if to <= from || to-from > ownWhole {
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
	grew := seen == nil
	if grew {
		h.mu.Lock()
		h.unseen++
		h.mu.Unlock()
	}
	if h.saw(seen) {
		grew = true
	} else if h.holding() {
		time.AfterFunc(heldFor, func() {
			if h.expire() {
				e.lagged.tell(coord.NoticeEvents)
			}
		})
	}
	if grew {
		e.lagged.tell(n)
	}
}
