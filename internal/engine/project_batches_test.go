package engine

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/mashiro/urdr/store"
)

func TestProjectBatchesShareOneTransactionAcrossLocalGroups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int64
		batches := projectBatches{
			apply: func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return nil },
			advance: func(ctx context.Context, shards []int16, apply store.AdvanceFunc) (int, bool, error) {
				n := calls.Add(1)
				if n == 1 {
					close(entered)
					<-release
				} else if !slices.Equal(shards, []int16{1, 2, 3}) {
					t.Errorf("shards=%v", shards)
				}
				// A retry's callback must replace, not add to, its previous counts.
				records := make([]store.Record, len(shards))
				for i, sh := range shards {
					records[i] = store.Record{Shard: sh, Seq: 1}
				}
				if err := apply(ctx, nil, records, nil); err != nil {
					return 0, false, err
				}
				if err := apply(ctx, nil, records, nil); err != nil {
					return 0, false, err
				}
				return len(records), false, nil
			},
		}
		first := make(chan struct{})
		go func() { defer close(first); _, _, _ = batches.submit(t.Context(), []int16{0}) }()
		<-entered
		results := make(chan int, 2)
		for _, shards := range [][]int16{{3, 1}, {2}} {
			go func() {
				n, _, err := batches.submit(t.Context(), shards)
				if err != nil {
					t.Error(err)
				}
				results <- n
			}()
		}
		synctest.Wait()
		close(release)
		<-first
		a, b := <-results, <-results
		if a+b != 3 || a == 0 || b == 0 {
			t.Errorf("per-group counts=%d,%d", a, b)
		}
		if calls.Load() != 2 {
			t.Errorf("transactions=%d, want 2", calls.Load())
		}
	})
}

func TestProjectBatchCancellationRollsBackEveryParticipatingGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		firstEntered, release, sharedEntered := make(chan struct{}), make(chan struct{}), make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int64
		batches := projectBatches{
			apply: func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return nil },
			advance: func(ctx context.Context, shards []int16, _ store.AdvanceFunc) (int, bool, error) {
				if calls.Add(1) == 1 {
					close(firstEntered)
					<-release
					return 0, false, nil
				}
				if !slices.Equal(shards, []int16{1, 2}) {
					t.Errorf("shared shards=%v", shards)
				}
				close(sharedEntered)
				<-ctx.Done()
				return 0, false, ctx.Err()
			},
		}
		first := make(chan struct{})
		go func() { defer close(first); _, _, _ = batches.submit(t.Context(), []int16{0}) }()
		<-firstEntered
		result := make(chan error, 2)
		go func() {
			n, _, err := batches.submit(t.Context(), []int16{1})
			if n != 0 {
				t.Error("aborted batch reported progress")
			}
			result <- err
		}()
		go func() { _, _, err := batches.submit(ctx, []int16{2}); result <- err }()
		synctest.Wait()
		close(release)
		<-first
		<-sharedEntered
		cancel()
		for range 2 {
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancel=%v", err)
			}
		}
		synctest.Wait()
	})
}

func TestProjectBatchesBoundCombinedShardCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		var calls atomic.Int64
		batches := projectBatches{
			apply: func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return nil },
			advance: func(_ context.Context, shards []int16, _ store.AdvanceFunc) (int, bool, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				if len(shards) > BatchSize {
					t.Errorf("unbounded batch: %d shards", len(shards))
				}
				return 0, false, nil
			},
		}
		first := make(chan struct{})
		go func() { defer close(first); _, _, _ = batches.submit(t.Context(), []int16{0}) }()
		<-entered
		done := make(chan struct{}, 3)
		for group := range 3 {
			shards := make([]int16, BatchSize/2)
			for i := range shards {
				shards[i] = int16(group*len(shards) + i)
			}
			go func() {
				_, _, err := batches.submit(t.Context(), shards)
				if err != nil {
					t.Error(err)
				}
				done <- struct{}{}
			}()
		}
		synctest.Wait()
		close(release)
		<-first
		for range 3 {
			<-done
		}
		if calls.Load() != 3 {
			t.Errorf("transactions=%d, want first plus two bounded batches", calls.Load())
		}
	})
}

func TestProjectBatchDoesNotReportRolledBackCounts(t *testing.T) {
	batches := projectBatches{
		apply: func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error { return nil },
		advance: func(ctx context.Context, _ []int16, apply store.AdvanceFunc) (int, bool, error) {
			if err := apply(ctx, nil, []store.Record{{Shard: 1, Seq: 1}}, nil); err != nil {
				return 0, false, err
			}
			// The retry finds that another process already advanced the checkpoint.
			return 0, false, nil
		},
	}
	n, _, err := batches.submit(t.Context(), []int16{1})
	if err != nil || n != 0 {
		t.Fatalf("rolled-back count=%d,%v", n, err)
	}
}

func TestProjectBatchPreservesFailureWithShardLocalPrefix(t *testing.T) {
	failure := errors.New("bad event")
	batches := projectBatches{
		apply: func(context.Context, store.Tx, []store.Record, *store.ProjectionVersion) error {
			return ApplyError{Index: 3, Run: 1, Key: store.EventKey{Shard: 2, Seq: 2}, Err: failure}
		},
		advance: func(ctx context.Context, _ []int16, apply store.AdvanceFunc) (int, bool, error) {
			return 0, false, apply(ctx, nil, []store.Record{{Shard: 1, Seq: 1}, {Shard: 1, Seq: 2}, {Shard: 2, Seq: 1}, {Shard: 2, Seq: 2}}, nil)
		},
	}
	n, _, err := batches.submit(t.Context(), []int16{1, 2})
	var got ApplyError
	if n != 0 || !errors.As(err, &got) || got.Index != 1 || got.Key.Shard != 2 || !errors.Is(err, failure) {
		t.Fatalf("failure=%d,%+v, want shard 2 prefix of one event", n, err)
	}
}
