package engine

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr/store"
)

// readStore counts ReadAfter calls, each waiting until release is closed.
type readStore struct {
	store.Store
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *readStore) ReadAfter(context.Context, uint64, int) ([]store.Record, bool, error) {
	s.calls.Add(1)
	s.started <- struct{}{}
	<-s.release
	return []store.Record{{Position: 2}}, false, nil
}

func TestTailsAtOnePositionShareARead(t *testing.T) {
	s := &readStore{started: make(chan struct{}, 10), release: make(chan struct{})}
	e := New(s)
	ctx := t.Context()
	var wg sync.WaitGroup
	results := make([][]store.Record, 3)
	wg.Go(func() { results[0], _, _ = e.tails.read(ctx, e, 1, 0) })
	<-s.started
	// Two more Tails at the position, woken by no broadcast since: they
	// join the read under way.
	for i := 1; i < 3; i++ {
		wg.Go(func() { results[i], _, _ = e.tails.read(ctx, e, 1, 0) })
	}
	// A Tail at another position reads for itself.
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, 5, 0) })
	<-s.started
	waitJoined(t, e, 1, 2)
	close(s.release)
	wg.Wait()
	if n := s.calls.Load(); n != 2 {
		t.Errorf("ReadAfter ran %d times, want 2", n)
	}
	for i, rs := range results {
		if len(rs) != 1 || rs[0].Position != 2 {
			t.Errorf("Tail %d read %v", i, rs)
		}
	}
}

func TestATailWokenAfterAReadBeganReadsAgain(t *testing.T) {
	s := &readStore{started: make(chan struct{}, 10), release: make(chan struct{})}
	e := New(s)
	ctx := t.Context()
	var wg sync.WaitGroup
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, 1, 0) })
	<-s.started
	// An event appended after the read began: a Tail woken by it must not
	// take the read's result, which may not have it.
	e.wake.broadcast()
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, 1, e.wake.generation()) })
	<-s.started
	close(s.release)
	wg.Wait()
	if n := s.calls.Load(); n != 2 {
		t.Errorf("ReadAfter ran %d times, want 2", n)
	}
}

// waitJoined waits until n Tails wait for the read after the position.
func waitJoined(t *testing.T, e *Engine, after uint64, n int) {
	t.Helper()
	for {
		e.tails.mu.Lock()
		r, ok := e.tails.reads[after]
		joined := ok && r.joined >= n
		e.tails.mu.Unlock()
		if joined {
			return
		}
		runtime.Gosched()
	}
}
