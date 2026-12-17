package main

import (
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"
)

// headCache holds immutable hybrid heads from confirmed group commits.
// A hit pins the read version and still requires read conflicts on every head.
type headCache struct {
	mixed bool
	mu    sync.Mutex
	byID  map[string]committedHead
	hits  atomic.Uint64
}

type committedHead struct {
	raw []byte
	at  time.Time
}

func (c *headCache) lookup(jobs []*job, now time.Time) (int64, [][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var v int64
	heads := make([][]byte, len(jobs))
	for i, x := range jobs {
		h, ok := c.byID[x.r.GetStreamId()]
		if !ok || now.Before(h.at) || now.Sub(h.at) >= 50*time.Millisecond {
			return 0, nil
		}
		version := int64(binary.BigEndian.Uint64(h.raw))
		if version <= 0 || !c.mixed && i > 0 && v != version {
			return 0, nil
		}
		v = max(v, version)
		heads[i] = h.raw
	}
	// An older copy may be missing a peer write already visible at v.
	// Read those heads normally in this transaction.
	hits := len(jobs)
	if c.mixed {
		for i, h := range heads {
			if int64(binary.BigEndian.Uint64(h)) != v {
				heads[i] = nil
				hits--
			}
		}
	}
	c.hits.Add(uint64(hits))
	return v, heads
}

func (c *headCache) publish(jobs []*job, bodies [][]byte, stamp []byte, last []uint16, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byID == nil || len(c.byID)+len(jobs) > 4096 {
		c.byID = make(map[string]committedHead)
	}
	for i, body := range bodies {
		if body == nil {
			continue
		}
		raw := make([]byte, 12+len(body))
		copy(raw, stamp)
		binary.BigEndian.PutUint16(raw[10:], last[i])
		copy(raw[12:], body)
		c.byID[jobs[i].r.GetStreamId()] = committedHead{raw, now}
	}
}
