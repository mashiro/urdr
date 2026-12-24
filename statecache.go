package urdr

import (
	"container/list"
	"hash/fnv"
	"slices"
	"sync"

	"github.com/mashiro/urdr/store"
)

const (
	defaultStateCache = 64 << 20
	stateCacheShards  = 32
	entryOverhead     = 128
)

// WithStateCache limits the bytes used for cached snapshots and events
// (64 MiB by default, 0 disables caching). Commands can fetch just the
// missing tail from the Cell. ExecuteSpeculative can try a decision from
// cached state before checking the stream version at commit.
func WithStateCache(bytes int64) Option {
	return func(a *App) { a.cache = newStateCache(bytes) }
}

type stateCache struct {
	shards [stateCacheShards]stateCacheShard
}

type stateCacheShard struct {
	mu      sync.Mutex
	limit   int64
	size    int64
	lru     list.List
	streams map[store.StreamRef]*list.Element
}

type cachedEvent struct {
	data    []byte
	decoded any
}

type cachedStream struct {
	ref store.StreamRef
	cachedState
	size int64
}

// cachedState is a stream's state as its snapshot at version base, or no
// snapshot at 0, and the events after it.
type cachedState struct {
	base     uint64
	snapshot []byte
	events   []cachedEvent
}

func (c cachedState) version() uint64 { return c.base + uint64(len(c.events)) }

func newStateCache(limit int64) *stateCache {
	if limit <= 0 {
		return nil
	}
	perShard := limit / stateCacheShards
	c := &stateCache{}
	for i := range c.shards {
		c.shards[i] = stateCacheShard{
			limit:   perShard,
			streams: map[store.StreamRef]*list.Element{},
		}
	}
	return c
}

func (c *stateCache) shard(ref store.StreamRef) *stateCacheShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ref.Type))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(ref.ID))
	return &c.shards[h.Sum32()%stateCacheShards]
}

// pinnedRef is the key of what reads of a given version keep of a stream. It is
// apart from what commands keep, which would otherwise start from an old
// version instead of the stream's snapshot.
func pinnedRef(ref store.StreamRef) store.StreamRef {
	return store.StreamRef{Type: ref.Type + "\x00pinned", ID: ref.ID}
}

func eventSize(data []byte) int64 { return int64(len(data)) + 40 }

func newCachedStream(ref store.StreamRef, state cachedState) *cachedStream {
	size := int64(entryOverhead + len(ref.Type) + len(ref.ID) + len(state.snapshot))
	for _, e := range state.events {
		size += eventSize(e.data)
	}
	return &cachedStream{ref: ref, cachedState: state, size: size}
}

// prefixVersion guesses the next fold's starting point without promoting
// an entry that a saved decision might never need.
func (c *stateCache) prefixVersion(ref store.StreamRef) uint64 {
	if c == nil {
		return 0
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if el := sh.streams[ref]; el != nil {
		return el.Value.(*cachedStream).version()
	}
	return 0
}

func (c *stateCache) get(ref store.StreamRef) (state cachedState, ok bool) {
	if c == nil {
		return cachedState{}, false
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	el, ok := sh.streams[ref]
	if !ok {
		return cachedState{}, false
	}
	sh.lru.MoveToFront(el)
	entry := el.Value.(*cachedStream)
	return entry.cachedState, true
}

func (c *stateCache) put(ref store.StreamRef, state cachedState) {
	if c == nil {
		return
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if el, ok := sh.streams[ref]; ok && el.Value.(*cachedStream).version() >= state.version() {
		return
	}
	entry := newCachedStream(ref, state)
	sh.set(entry)
}

func (c *stateCache) fits(ref store.StreamRef, size int64) bool {
	if c == nil {
		return false
	}
	return size <= c.shard(ref).limit/2
}

func (c *stateCache) appended(ref store.StreamRef, records []store.Record) {
	if c == nil || len(records) == 0 {
		return
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	first := records[0].Version
	var kept cachedState
	known := false
	if el, ok := sh.streams[ref]; ok {
		cached := el.Value.(*cachedStream)
		switch {
		case cached.version() >= records[len(records)-1].Version:
			return
		case cached.version() == first-1:
			kept, known = cached.cachedState, true
		default:
			sh.remove(el)
		}
	}
	if !known && first != 1 {
		return
	}
	events := make([]cachedEvent, len(kept.events), len(kept.events)+len(records))
	copy(events, kept.events)
	for _, r := range records {
		events = append(events, cachedEvent{data: r.Data, decoded: r.Decoded})
	}
	kept.events = events
	sh.set(newCachedStream(ref, kept))
}

// snapshotted replaces what is kept of the stream up to version by the
// snapshot stored at it, so that the kept events do not grow with the
// stream.
func (c *stateCache) snapshotted(ref store.StreamRef, version uint64, snapshot []byte) {
	if c == nil {
		return
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	el, ok := sh.streams[ref]
	if !ok {
		return
	}
	cached := el.Value.(*cachedStream)
	if version <= cached.base || version > cached.version() {
		return
	}
	entry := newCachedStream(ref, cachedState{
		base:     version,
		snapshot: snapshot,
		events:   slices.Clone(cached.events[version-cached.base:]),
	})
	sh.set(entry)
}

// clear drops everything.
func (c *stateCache) clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		sh.lru.Init()
		clear(sh.streams)
		sh.size = 0
		sh.mu.Unlock()
	}
}

// forgetStream drops all that is kept of the stream.
func (c *stateCache) forgetStream(ref store.StreamRef) {
	c.forget(ref)
	c.forget(pinnedRef(ref))
}

func (c *stateCache) forget(key store.StreamRef) {
	if c == nil {
		return
	}
	sh := c.shard(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if el, ok := sh.streams[key]; ok {
		sh.remove(el)
	}
}

func (sh *stateCacheShard) set(entry *cachedStream) {
	if el, ok := sh.streams[entry.ref]; ok {

		sh.remove(el)
	}
	if entry.size > sh.limit/2 {
		return
	}
	sh.streams[entry.ref] = sh.lru.PushFront(entry)
	sh.size += entry.size
	for sh.size > sh.limit {
		sh.remove(sh.lru.Back())
	}
}

func (sh *stateCacheShard) remove(el *list.Element) {
	entry := sh.lru.Remove(el).(*cachedStream)
	delete(sh.streams, entry.ref)
	sh.size -= entry.size
}
