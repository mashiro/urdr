package sqlite

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

// pollInterval is how often Listen checks for changes another process made.
const pollInterval = 200 * time.Millisecond

// Listen implements store.Store: changes in this process are announced as
// they are made; another process's changes to the file, on the next poll.
func (s *Store) Listen(ctx context.Context, notify func(store.Notice)) error {
	l := &listener{signal: make(chan struct{}, 1)}
	s.mu.Lock()
	s.listeners[l] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.listeners, l)
		s.mu.Unlock()
	}()
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	version := func() (int64, error) {
		var v int64
		err := conn.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&v)
		return v, err
	}
	seen, err := version()
	if err != nil {
		return err
	}
	notify(store.NoticeListening)
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.signal:
			for _, n := range l.take() {
				notify(n)
			}
		case <-tick.C:
			v, err := version()
			if err != nil {
				return err
			}
			if v != seen {
				// Any connection's commit changes it, this process's
				// too; what wakes up checks without the write lock
				// whether there is anything to do.
				seen = v
				notify(store.NoticeListening) // anything may have changed
			}
		}
	}
}

// announce tells this process's listeners what changed, once the
// transaction in ctx (if any) has committed.
func (s *Store) announce(ctx context.Context, n store.Notice) {
	if st := s.stateFrom(ctx); st != nil {
		st.notices = append(st.notices, n)
		return
	}
	s.broadcast(n)
}

func (s *Store) broadcast(n store.Notice) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for l := range s.listeners {
		l.add(n)
	}
}

// listener is a Listen call's pending notices: repeats of a notice not yet
// taken are one notice.
type listener struct {
	signal  chan struct{}
	mu      sync.Mutex
	pending []store.Notice
}

func (l *listener) add(n store.Notice) {
	l.mu.Lock()
	if !slices.Contains(l.pending, n) {
		l.pending = append(l.pending, n)
	}
	l.mu.Unlock()
	select {
	case l.signal <- struct{}{}:
	default: // already signalled
	}
}

func (l *listener) take() []store.Notice {
	l.mu.Lock()
	defer l.mu.Unlock()
	pending := l.pending
	l.pending = nil
	return pending
}
