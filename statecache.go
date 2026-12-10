package urdr

import (
	"container/list"
	"hash/fnv"
	"sync"

	"github.com/mashiro/urdr/store"
)

const (
	defaultStateCache = 64 << 20
	stateCacheShards  = 32
	entryOverhead     = 128
)

// WithStateCache sets how many bytes of streams' events the App keeps in
// memory so commands can fold stream state without reading PostgreSQL
// (64 MiB by default; 0 disables caching). Streams with SnapshotEvery are
// not cached. After detecting another writer, commands load the cached
// stream's tail before deciding until that entry is evicted.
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
	ref    store.StreamRef
	events []cachedEvent
	size   int64
	shared bool
}

func (c *cachedStream) version() uint64 { return uint64(len(c.events)) }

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

func eventSize(data []byte) int64 { return int64(len(data)) + 40 }

func newCachedStream(ref store.StreamRef, events []cachedEvent) *cachedStream {
	size := int64(entryOverhead + len(ref.Type) + len(ref.ID))
	for _, e := range events {
		size += eventSize(e.data)
	}
	return &cachedStream{ref: ref, events: events, size: size}
}

func (c *stateCache) get(ref store.StreamRef) (events []cachedEvent, shared, ok bool) {
	if c == nil {
		return nil, false, false
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	el, ok := sh.streams[ref]
	if !ok {
		return nil, false, false
	}
	sh.lru.MoveToFront(el)
	entry := el.Value.(*cachedStream)
	return entry.events, entry.shared, true
}

func (c *stateCache) put(ref store.StreamRef, events []cachedEvent, replace bool) {
	if c == nil {
		return
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if el, ok := sh.streams[ref]; ok && !replace && el.Value.(*cachedStream).version() >= uint64(len(events)) {
		return
	}
	entry := newCachedStream(ref, events)
	if el, ok := sh.streams[ref]; ok && replace && el.Value.(*cachedStream).version() < entry.version() {
		// A fresh read found events missing from our optimistic cache.
		entry.shared = true
	}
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
	var kept []cachedEvent
	if el, ok := sh.streams[ref]; ok {
		cached := el.Value.(*cachedStream)
		switch {
		case cached.version() >= records[len(records)-1].Version:
			return
		case cached.version() == first-1:
			kept = cached.events
		default:
			sh.remove(el)
		}
	}
	if kept == nil && first != 1 {
		return
	}
	events := make([]cachedEvent, len(kept), len(kept)+len(records))
	copy(events, kept)
	for _, r := range records {
		events = append(events, cachedEvent{data: r.Data, decoded: r.Decoded})
	}
	sh.set(newCachedStream(ref, events))
}

func (c *stateCache) forget(ref store.StreamRef) {
	if c == nil {
		return
	}
	sh := c.shard(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if el, ok := sh.streams[ref]; ok {
		sh.remove(el)
	}
}

func (sh *stateCacheShard) set(entry *cachedStream) {
	if el, ok := sh.streams[entry.ref]; ok {
		entry.shared = entry.shared || el.Value.(*cachedStream).shared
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
