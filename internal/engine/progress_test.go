package engine

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/store"
)

func TestProgressSharesSnapshotButValidatesEachToken(t *testing.T) {
	var reads progressReads
	var calls atomic.Int64
	entered, release := make(chan struct{}), make(chan struct{})
	read := func(ctx context.Context, _ string, shards []int16) ([]store.FollowerPosition, error) {
		if calls.Add(1) == 1 {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []store.FollowerPosition{{Shard: 1, Head: 10, Seq: 5}}, nil
	}
	first := make(chan error, 1)
	go func() {
		_, err := reads.reached(t.Context(), "v", []store.EventKey{{Shard: 1, Seq: 1}}, read)
		first <- err
	}()
	<-entered
	results := make(chan error, 32)
	for i := range 32 {
		go func() {
			seq := uint64(5)
			if i%2 == 1 {
				seq = 11
			}
			ok, err := reads.reached(t.Context(), "v", []store.EventKey{{Shard: 1, Seq: seq}}, read)
			if seq == 11 {
				if !errors.Is(err, store.ErrUnknownPosition) {
					results <- errors.New("invalid token accepted")
					return
				}
			} else if err != nil || !ok {
				results <- errors.New("valid token rejected")
				return
			}
			results <- nil
		}()
	}
	// Keep the first query in flight until all later requests are queued.
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		reads.mu.Lock()
		n := len(reads.pending["v"])
		reads.mu.Unlock()
		if n == 32 {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("requests did not queue")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	for range 32 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("queries=%d, want 2", calls.Load())
	}
	// A later call must read again, never inherit a positive result after reset.
	ok, err := reads.reached(t.Context(), "v", []store.EventKey{{Shard: 1, Seq: 5}}, func(context.Context, string, []int16) ([]store.FollowerPosition, error) {
		return []store.FollowerPosition{{Shard: 1, Head: 10, Seq: 0}}, nil
	})
	if err != nil || ok {
		t.Fatalf("reset progress=%v,%v", ok, err)
	}
}

func TestProgressCallerCancellationDoesNotCancelOtherWaiters(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	read := func(ctx context.Context, _ string, _ []int16) ([]store.FollowerPosition, error) {
		close(entered)
		select {
		case <-release:
			return []store.FollowerPosition{{Shard: 1, Head: 1, Seq: 1}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	first := progressRequest{ctx: ctx, keys: []store.EventKey{{Shard: 1, Seq: 1}}, read: read, result: make(chan progressResult, 1)}
	second := progressRequest{ctx: t.Context(), keys: first.keys, read: read, result: make(chan progressResult, 1)}
	reads := progressReads{pending: map[string][]progressRequest{"v": {first, second}}}
	go reads.run("v")
	<-entered
	cancel()
	close(release)
	select {
	case got := <-second.result:
		if got.err != nil || !got.reached {
			t.Fatalf("shared read=%v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("other waiter was stranded")
	}
}

func TestProgressStartsIdleReadWithoutCollectionDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads progressReads
		started := time.Now()
		reached, err := reads.reached(t.Context(), "view", []store.EventKey{{Shard: 1, Seq: 1}}, func(context.Context, string, []int16) ([]store.FollowerPosition, error) {
			if delay := time.Since(started); delay != 0 {
				t.Errorf("idle read delayed by %s", delay)
			}
			return []store.FollowerPosition{{Shard: 1, Head: 1, Seq: 1}}, nil
		})
		if err != nil || !reached {
			t.Fatalf("reached=%v err=%v", reached, err)
		}
	})
}

func TestProgressSharesWorkerAndAwaitReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var reads progressReads
		var calls atomic.Int64
		entered, release := make(chan struct{}), make(chan struct{})
		read := func(_ context.Context, _ string, shards []int16) ([]store.FollowerPosition, error) {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			} else if !slices.Equal(shards, []int16{1, 2, 3}) {
				t.Errorf("combined shards=%v", shards)
			}
			return []store.FollowerPosition{{Shard: 1, Head: 10, Seq: 10}, {Shard: 2, Head: 10, Seq: 5}}, nil
		}
		first := make(chan struct{})
		go func() { defer close(first); _, _, _ = reads.behind(t.Context(), "v", []int16{1}, read) }()
		<-entered
		worker := make(chan []int16, 1)
		go func() {
			got, caught, err := reads.behind(t.Context(), "v", []int16{1, 2, 3}, read)
			if err != nil {
				t.Error(err)
			}
			// Where it is on the shard it has nothing left on, and on no other.
			if len(caught) != 1 || caught[1] != 10 {
				t.Errorf("caught = %v, want shard 1 at 10", caught)
			}
			worker <- got
		}()
		waiter := make(chan bool, 1)
		go func() {
			got, err := reads.reached(t.Context(), "v", []store.EventKey{{Shard: 2, Seq: 5}}, read)
			if err != nil {
				t.Error(err)
			}
			waiter <- got
		}()
		synctest.Wait()
		close(release)
		<-first
		if got := <-worker; !slices.Equal(got, []int16{2}) {
			t.Errorf("behind=%v", got)
		}
		if !<-waiter {
			t.Error("committed position was not reached")
		}
		if calls.Load() != 2 {
			t.Errorf("queries=%d, want 2", calls.Load())
		}
	})
}
