package urdr

import (
	"hash/maphash"
	"reflect"
	"sync"

	"github.com/mashiro/urdr/store"
)

// defaultStateCache is how many bytes of events an App keeps in memory for
// its commands by default (WithStateCache).
const defaultStateCache = 64 << 20

// stateCacheShards is the number of shards for caches large enough to
// partition (power of two).
const stateCacheShards = 64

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

// stateCache keeps streams' decoded events (or folded value state for
// pure-value state types) for commands to build their state from without
// reading the database or unmarshaling again. Sharded with an intrusive
// LRU list per shard to avoid lock contention and list-node allocations.
type stateCache struct {
	limit  int64
	seed   maphash.Seed
	mask   uint64
	shards []stateCacheShard
}

type stateCacheShard struct {
	mu      sync.Mutex
	limit   int64
	size    int64
	head    *cachedStream // most recently used
	tail    *cachedStream // least recently used
	streams map[store.StreamRef]*cachedStream
	_       [16]byte // pad to avoid false sharing across cache lines
}

// cachedStream is one stream's cached entry in a shard's intrusive LRU.
// For pure-value state types (hasState == true), state holds the folded S
// at version and events is nil; otherwise events holds the decoded, upcast
// events (E values) from version 1 to version.
//
// The events slice header is never mutated in place once stored (appends
// allocate a new slice), so callers may read events after releasing mu.
type cachedStream struct {
	ref      store.StreamRef
	version  uint64
	hasState bool
	state    any
	events   []any
	size     int64
	prev     *cachedStream
	next     *cachedStream
}

// newStateCache returns a cache of at most limit bytes, or nil (keeping
// nothing) when limit is 0 or less.
func newStateCache(limit int64) *stateCache {
	if limit <= 0 {
		return nil
	}
	n := 1
	if limit >= stateCacheShards*1024 {
		n = stateCacheShards
	}
	shards := make([]stateCacheShard, n)
	perShard := limit / int64(n)
	for i := range shards {
		shards[i] = stateCacheShard{
			limit:   perShard,
			streams: map[store.StreamRef]*cachedStream{},
		}
	}
	return &stateCache{
		limit:  limit,
		seed:   maphash.MakeSeed(),
		mask:   uint64(n - 1),
		shards: shards,
	}
}

func (c *stateCache) shardFor(ref store.StreamRef) *stateCacheShard {
	if c.mask == 0 {
		return &c.shards[0]
	}
	var h maphash.Hash
	h.SetSeed(c.seed)
	_, _ = h.WriteString(ref.Type)
	_ = h.WriteByte(0)
	_, _ = h.WriteString(ref.ID)
	return &c.shards[h.Sum64()&c.mask]
}

// entryOverhead is what an entry costs besides its events' data, roughly.
const entryOverhead = 128

// eventSize is what keeping an event's data costs.
func eventSize(data []byte) int64 { return int64(len(data)) + 24 }

// baseSize is an empty entry's size.
func baseSize(ref store.StreamRef) int64 { return int64(entryOverhead + len(ref.Type) + len(ref.ID)) }

// fits reports whether a stream whose events cost size bytes
// (eventSize) may be kept.
func (c *stateCache) fits(size int64) bool {
	return c != nil && size <= c.maxEntry()
}

func (c *stateCache) maxEntry() int64 {
	m := c.limit / 8
	if per := c.shards[0].limit; m > per {
		return per
	}
	return m
}

// get returns the stream's cached entry: either (state, version, nil, true, true)
// for a value-state entry, or (nil, version, events, false, true) for a
// decoded-events entry.
func (c *stateCache) get(ref store.StreamRef) (state any, version uint64, events []any, hasState, ok bool) {
	if c == nil {
		return nil, 0, nil, false, false
	}
	sh := c.shardFor(ref)
	sh.mu.Lock()
	e, found := sh.streams[ref]
	if !found {
		sh.mu.Unlock()
		return nil, 0, nil, false, false
	}
	sh.moveToFront(e)
	state, version, events, hasState = e.state, e.version, e.events, e.hasState
	sh.mu.Unlock()
	return state, version, events, hasState, true
}

// putState stores a pure-value stream's folded state at version, with size
// bytes accounted for its events.
func (c *stateCache) putState(ref store.StreamRef, state any, version uint64, eventsBytes int64, replace bool) {
	if c == nil {
		return
	}
	size := baseSize(ref) + eventsBytes
	maxEntry := c.maxEntry()
	sh := c.shardFor(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.streams[ref]; ok {
		if !replace && e.version >= version {
			return
		}
		if size > maxEntry {
			sh.remove(e)
			return
		}
		sh.size += size - e.size
		e.version, e.hasState, e.state, e.events, e.size = version, true, state, nil, size
		sh.moveToFront(e)
		sh.evict()
		return
	}
	if size > maxEntry {
		return
	}
	sh.insert(&cachedStream{ref: ref, version: version, hasState: true, state: state, size: size})
}

// putEvents stores a stream's decoded, upcast events from version 1 on.
func (c *stateCache) putEvents(ref store.StreamRef, events []any, eventsBytes int64, replace bool) {
	if c == nil {
		return
	}
	size := baseSize(ref) + eventsBytes
	version := uint64(len(events))
	maxEntry := c.maxEntry()
	sh := c.shardFor(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.streams[ref]; ok {
		if !replace && e.version >= version {
			return
		}
		if size > maxEntry {
			sh.remove(e)
			return
		}
		sh.size += size - e.size
		e.version, e.hasState, e.state, e.events, e.size = version, false, nil, events, size
		sh.moveToFront(e)
		sh.evict()
		return
	}
	if size > maxEntry {
		return
	}
	sh.insert(&cachedStream{ref: ref, version: version, events: events, size: size})
}

// appendedState updates a pure-value stream's cached state after a command
// appended records in version order, folding them with fold onto the kept
// state (or zero state when first == 1).
func (c *stateCache) appendedState(ref store.StreamRef, records []store.Record, fold func(state any, records []store.Record) (any, bool)) {
	if c == nil || len(records) == 0 {
		return
	}
	first := records[0].Version
	last := records[len(records)-1].Version
	var added int64
	for i := range records {
		added += eventSize(records[i].Data)
	}
	maxEntry := c.maxEntry()
	sh := c.shardFor(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.streams[ref]
	if ok {
		switch {
		case e.version >= last:
			return
		case e.version == first-1 && e.hasState:
			next, valid := fold(e.state, records)
			if !valid {
				sh.remove(e)
				return
			}
			newSize := e.size + added
			if newSize > maxEntry {
				sh.remove(e)
				return
			}
			sh.size += added
			e.version, e.state, e.size = last, next, newSize
			sh.moveToFront(e)
			sh.evict()
			return
		default:
			sh.remove(e)
		}
	}
	if first != 1 {
		return
	}
	size := baseSize(ref) + added
	if size > maxEntry {
		return
	}
	next, valid := fold(nil, records)
	if !valid {
		return
	}
	sh.insert(&cachedStream{ref: ref, version: last, hasState: true, state: next, size: size})
}

// appendedEvents adds the decoded events a command appended to a stream,
// in version order, to the ones kept of it.
func (c *stateCache) appendedEvents(ref store.StreamRef, records []store.Record, decoded []any) {
	if c == nil || len(records) == 0 || len(decoded) != len(records) {
		return
	}
	first := records[0].Version
	last := records[len(records)-1].Version
	var added int64
	for i := range records {
		added += eventSize(records[i].Data)
	}
	maxEntry := c.maxEntry()
	sh := c.shardFor(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.streams[ref]; ok {
		switch {
		case e.version >= last:
			return
		case e.version == first-1 && !e.hasState:
			newSize := e.size + added
			if newSize > maxEntry {
				sh.remove(e)
				return
			}
			// A new slice: the one kept may be in use by concurrent readers.
			events := make([]any, len(e.events), len(e.events)+len(decoded))
			copy(events, e.events)
			events = append(events, decoded...)
			sh.size += added
			e.version, e.events, e.size = last, events, newSize
			sh.moveToFront(e)
			sh.evict()
			return
		default:
			sh.remove(e)
		}
	}
	if first != 1 {
		return
	}
	size := baseSize(ref) + added
	if size > maxEntry {
		return
	}
	events := make([]any, len(decoded))
	copy(events, decoded)
	sh.insert(&cachedStream{ref: ref, version: last, events: events, size: size})
}

// forget stops keeping a stream.
func (c *stateCache) forget(ref store.StreamRef) {
	if c == nil {
		return
	}
	sh := c.shardFor(ref)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if e, ok := sh.streams[ref]; ok {
		sh.remove(e)
	}
}

func (sh *stateCacheShard) insert(e *cachedStream) {
	sh.streams[e.ref] = e
	e.prev = nil
	e.next = sh.head
	if sh.head != nil {
		sh.head.prev = e
	} else {
		sh.tail = e
	}
	sh.head = e
	sh.size += e.size
	sh.evict()
}

func (sh *stateCacheShard) moveToFront(e *cachedStream) {
	if sh.head == e {
		return
	}
	if e.prev != nil {
		e.prev.next = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		sh.tail = e.prev
	}
	e.prev = nil
	e.next = sh.head
	if sh.head != nil {
		sh.head.prev = e
	} else {
		sh.tail = e
	}
	sh.head = e
}

func (sh *stateCacheShard) remove(e *cachedStream) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		sh.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		sh.tail = e.prev
	}
	e.prev, e.next = nil, nil
	delete(sh.streams, e.ref)
	sh.size -= e.size
}

func (sh *stateCacheShard) evict() {
	for sh.size > sh.limit && sh.tail != nil {
		sh.remove(sh.tail)
	}
}

// isValueType reports whether values of t contain no reference types
// (pointers, slices, maps, interfaces, channels, funcs, unsafe.Pointer),
// so copying a value of t produces an independent copy with no shared
// mutable state.
func isValueType(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128,
		reflect.String:
		return true
	case reflect.Array:
		return isValueType(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if !isValueType(t.Field(i).Type) {
				return false
			}
		}
		return true
	case reflect.Invalid, reflect.Chan, reflect.Func, reflect.Interface, reflect.Map,
		reflect.Pointer, reflect.Slice, reflect.UnsafePointer:
		return false
	}
	return false
}
