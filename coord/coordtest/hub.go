package coordtest

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/mashiro/urdr/coord"
)

// Hub is a Signal and Leases that work, in the test's memory: the Stores
// a test opens with one Hub are processes that hear each other's notices
// and hold each lease one at a time, as processes that share a service
// do. The zero value is ready to use.
type Hub struct {
	// Published counts the calls of Publish, Delivered the notices Listen
	// told of (NoticeListening not counted), and Granted the leases
	// given.
	Published, Delivered, Granted atomic.Int64

	mu        sync.Mutex
	listeners map[*hubListener]struct{}
	held      map[string]*hubLease
}

// hubListener is what one Listen call has yet to tell of.
type hubListener struct {
	mu      sync.Mutex
	notices []coord.Notice
	arrived chan struct{}
}

// Publish implements coord.Signal.
func (h *Hub) Publish(ctx context.Context, notices ...coord.Notice) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.Published.Add(1)
	h.mu.Lock()
	defer h.mu.Unlock()
	for l := range h.listeners {
		l.mu.Lock()
		l.notices = append(l.notices, notices...)
		l.mu.Unlock()
		select {
		case l.arrived <- struct{}{}:
		default: // already told
		}
	}
	return nil
}

// Listen implements coord.Signal.
func (h *Hub) Listen(ctx context.Context, notify func(coord.Notice)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l := &hubListener{arrived: make(chan struct{}, 1)}
	h.mu.Lock()
	if h.listeners == nil {
		h.listeners = map[*hubListener]struct{}{}
	}
	h.listeners[l] = struct{}{}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.listeners, l)
		h.mu.Unlock()
	}()
	notify(coord.NoticeListening)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.arrived:
		}
		l.mu.Lock()
		notices := l.notices
		l.notices = nil
		l.mu.Unlock()
		for _, n := range notices {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			h.Delivered.Add(1)
			notify(n)
		}
	}
}

// TryAcquire implements coord.Leases.
func (h *Hub) TryAcquire(ctx context.Context, name string) (coord.Lease, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, held := h.held[name]; held {
		return nil, false, nil
	}
	if h.held == nil {
		h.held = map[string]*hubLease{}
	}
	l := &hubLease{hub: h, name: name, lost: make(chan struct{})}
	h.held[name] = l
	h.Granted.Add(1)
	return l, true, nil
}

// Holds reports whether the named lease is held.
func (h *Hub) Holds(name string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, held := h.held[name]
	return held
}

// hubLease is a lease a Hub gave.
type hubLease struct {
	hub  *Hub
	name string
	lost chan struct{}
}

// Lost implements coord.Lease.
func (l *hubLease) Lost() <-chan struct{} { return l.lost }

// Release implements coord.Lease.
func (l *hubLease) Release(context.Context) error {
	l.hub.mu.Lock()
	defer l.hub.mu.Unlock()
	if l.hub.held[l.name] == l {
		delete(l.hub.held, l.name)
		close(l.lost)
	}
	return nil
}
