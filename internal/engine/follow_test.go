package engine

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

type readStore struct {
	store.Store
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

func (s *readStore) ReadAfter(_ context.Context, cursor logcursor.Cursor, _ []int16, _ int) ([]store.Record, logcursor.Cursor, error) {
	s.calls.Add(1)
	s.started <- struct{}{}
	<-s.release
	next := cursor.Clone()
	next[0] = 2
	return []store.Record{{Shard: 0, Seq: 2}}, next, nil
}

func TestTailsAtOneCursorShareARead(t *testing.T) {
	s := &readStore{started: make(chan struct{}, 10), release: make(chan struct{})}
	e := New(s)
	ctx := t.Context()
	c1 := logcursor.Cursor{0: 1}
	c5 := logcursor.Cursor{0: 5}
	var wg sync.WaitGroup
	results := make([][]store.Record, 3)
	wg.Go(func() { results[0], _, _ = e.tails.read(ctx, e, c1, nil, 0) })
	<-s.started
	for i := 1; i < 3; i++ {
		wg.Go(func() { results[i], _, _ = e.tails.read(ctx, e, c1, nil, 0) })
	}
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, c5, nil, 0) })
	<-s.started
	waitJoined(t, e, tailKey(c1, nil), 2)
	close(s.release)
	wg.Wait()
	if n := s.calls.Load(); n != 2 {
		t.Errorf("ReadAfter ran %d times, want 2", n)
	}
	for i, rs := range results {
		if len(rs) != 1 || rs[0].Seq != 2 {
			t.Errorf("Tail %d read %v", i, rs)
		}
	}
}

func TestATailWokenAfterAReadBeganReadsAgain(t *testing.T) {
	s := &readStore{started: make(chan struct{}, 10), release: make(chan struct{})}
	e := New(s)
	ctx := t.Context()
	c1 := logcursor.Cursor{0: 1}
	var wg sync.WaitGroup
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, c1, nil, 0) })
	<-s.started
	e.wake.broadcast()
	wg.Go(func() { _, _, _ = e.tails.read(ctx, e, c1, nil, e.wake.generation()) })
	<-s.started
	close(s.release)
	wg.Wait()
	if n := s.calls.Load(); n != 2 {
		t.Errorf("ReadAfter ran %d times, want 2", n)
	}
}

func waitJoined(t *testing.T, e *Engine, key string, n int) {
	t.Helper()
	for {
		e.tails.mu.Lock()
		r, ok := e.tails.reads[key]
		joined := ok && r.joined >= n
		e.tails.mu.Unlock()
		if joined {
			return
		}
		runtime.Gosched()
	}
}

func TestStoppedWorkerRechecksWithoutAResumeNotice(t *testing.T) {
	e := New(nil)
	e.listening.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := waiter{e: e}
	if !w.resume(ctx, make(chan struct{})) {
		t.Fatal("a stopped worker must recheck persisted state even when a live listener misses a resume notice")
	}
}
