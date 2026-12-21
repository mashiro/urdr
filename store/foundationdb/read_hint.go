//go:build fdb

package foundationdb

import (
	"sync"
	"sync/atomic"
	"time"
)

// readHint belongs to a single live gateway and database. Only the first
// attempt of a conflict-tracked write may use its observed version.
type readHint struct {
	mu        sync.Mutex
	at        time.Time
	committed int64
	used      atomic.Uint64
}

func (h *readHint) observe(v int64, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if v > h.committed {
		h.committed = v
		h.at = now
	}
}

func (h *readHint) version(now time.Time) int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if now.Before(h.at) || now.Sub(h.at) >= 10*time.Millisecond {
		return 0
	}
	return h.committed
}
