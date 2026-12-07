package urdr

import (
	"container/list"
	"sync"

	"github.com/mashiro/urdr/store"
)

// defaultStateCache is how many bytes of events an App keeps in memory for
// its commands by default (WithStateCache).
const defaultStateCache = 64 << 20

// WithStateCache sets how many bytes of streams' events the App keeps in
// memory, so that a command builds its stream's state without reading the
// stream (64 MiB by default; 0 keeps none). The streams kept are the ones
// commands used last; a stream type with SnapshotEvery is not kept.
//
// The events kept are ones committed, but another process may have
// appended to the stream since, so a state built from them may be behind
// the database. A command decided on it is still checked: appending its
// events fails when the stream has moved on, and the command is decided
// again on what the database holds, as when another command appended
// first. A command whose handler fails, that decides no event for a
// stream, that finds its stream at another version than
// WithExpectedVersion's, or whose stream was deleted, is decided again on
// the database's state before that counts.
func WithStateCache(bytes int64) Option {
	return func(a *App) { a.cache = newStateCache(bytes) }
}

// stateCache keeps streams' events, as stored, for commands to build their
// state from. A stream's entry holds its events from the first to its
// version; the entries least recently used go first when the events
// together are over the limit. An entry is never changed once kept, so
// that a command reads it without holding the lock: one with more events
// replaces it.
type stateCache struct {
	mu      sync.Mutex
	limit   int64
	size    int64
	lru     list.List // of *cachedStream, the most recently used first
	streams map[store.StreamRef]*list.Element
}

// cachedStream is a stream's events from the first to its version.
type cachedStream struct {
	ref store.StreamRef
	// events are the events' data: events[i] is version i+1's.
	events [][]byte
	size   int64
}

func (c *cachedStream) version() uint64 { return uint64(len(c.events)) }

// newStateCache returns a cache of at most limit bytes, or nil (keeping
// nothing) when limit is 0 or less.
func newStateCache(limit int64) *stateCache {
	if limit <= 0 {
		return nil
	}
	return &stateCache{limit: limit, streams: map[store.StreamRef]*list.Element{}}
}

// entryOverhead is what an entry costs besides its events' data, roughly.
const entryOverhead = 128

func newCachedStream(ref store.StreamRef, events [][]byte) *cachedStream {
	size := int64(entryOverhead + len(ref.Type) + len(ref.ID))
	for _, e := range events {
		size += eventSize(e)
	}
	return &cachedStream{ref: ref, events: events, size: size}
}

// get returns the stream's events kept, if any.
func (c *stateCache) get(ref store.StreamRef) ([][]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.streams[ref]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(el)
	return el.Value.(*cachedStream).events, true
}

// put keeps a stream's events from the first to the last, read from the
// database: in place of the ones kept with replace, or else unless more of
// them are kept already. The cache owns events from then on.
func (c *stateCache) put(ref store.StreamRef, events [][]byte, replace bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.streams[ref]; ok && !replace && el.Value.(*cachedStream).version() >= uint64(len(events)) {
		return
	}
	c.set(newCachedStream(ref, events))
}

// eventSize is what keeping an event's data costs.
func eventSize(data []byte) int64 { return int64(len(data)) + 24 }

// fits reports whether a stream whose events cost size bytes
// (eventSize) may be kept (see set).
func (c *stateCache) fits(size int64) bool {
	return c != nil && size <= c.limit/8
}

// appended adds the events a command appended to a stream, in version
// order, to the ones kept of it. When the ones kept do not end just before
// them, some other process's events may be missing in between, and the
// stream is no longer kept, unless the events are the stream's first.
func (c *stateCache) appended(ref store.StreamRef, records []store.Record) {
	if c == nil || len(records) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	first := records[0].Version
	var kept [][]byte
	if el, ok := c.streams[ref]; ok {
		cached := el.Value.(*cachedStream)
		switch {
		case cached.version() >= records[len(records)-1].Version:
			// Read back from the database already.
			return
		case cached.version() == first-1:
			kept = cached.events
		default:
			c.remove(el)
		}
	}
	if kept == nil && first != 1 {
		return
	}
	// A new slice: the one kept may be in use.
	events := make([][]byte, len(kept), len(kept)+len(records))
	copy(events, kept)
	for _, r := range records {
		events = append(events, r.Data)
	}
	c.set(newCachedStream(ref, events))
}

// forget stops keeping a stream.
func (c *stateCache) forget(ref store.StreamRef) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.streams[ref]; ok {
		c.remove(el)
	}
}

// set keeps the entry, in place of the stream's, and evicts the entries
// least recently used while the cache is over its limit. An entry over an
// eighth of the limit is not kept: it would push out many others.
func (c *stateCache) set(entry *cachedStream) {
	if el, ok := c.streams[entry.ref]; ok {
		c.remove(el)
	}
	if entry.size > c.limit/8 {
		return
	}
	c.streams[entry.ref] = c.lru.PushFront(entry)
	c.size += entry.size
	for c.size > c.limit {
		c.remove(c.lru.Back())
	}
}

func (c *stateCache) remove(el *list.Element) {
	entry := c.lru.Remove(el).(*cachedStream)
	delete(c.streams, entry.ref)
	c.size -= entry.size
}
