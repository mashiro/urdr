//go:build densesystem

package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHybridWorkers(t *testing.T) {
	var delivered, tasks atomic.Int64
	started := make(chan struct{}, 4)
	resume := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second*3)
	defer cancel()
	result := startCopy(ctx, 4, 128, &delivered, func(ctx context.Context, _ int) (int, error) {
		n := tasks.Add(1)
		if n <= 4 {
			started <- struct{}{}
			select {
			case <-resume:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		if n <= 64 {
			return 2, nil
		}
		return 0, nil
	})
	for range 4 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("workers did not overlap")
		}
	}
	close(resume)
	got := <-result
	if got.finished.IsZero() || got.err != nil || got.n != 128 || delivered.Load() != 128 || len(got.times) != 64 {
		t.Fatal(got)
	}
	stop := errors.New("save failed")
	delivered.Store(0)
	got = <-startCopy(ctx, 4, 128, &delivered, func(ctx context.Context, _ int) (int, error) {
		return 0, stop
	})
	if !errors.Is(got.err, stop) || got.n != 0 || delivered.Load() != 0 {
		t.Fatal(got)
	}
}

type copyResult struct {
	n        int
	err      error
	times    []time.Duration
	finished time.Time
}

// startCopy waits for all workers even after the first storage error.
// A single subscriber owns durable progress across independent shards.
func startCopy(ctx context.Context, workers, total int, delivered *atomic.Int64, page func(context.Context, int) (int, error)) <-chan copyResult {
	done := make(chan copyResult, 1)
	go func() {
		ctx, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		var wg sync.WaitGroup
		results := make([][]time.Duration, workers)
		for i := range workers {
			wg.Go(func() {
				for ctx.Err() == nil && delivered.Load() < int64(total) {
					at := time.Now()
					n, err := page(ctx, i)
					if err != nil {
						cancel(err)
						return
					}
					if n > 0 {
						results[i] = append(results[i], time.Since(at))
						delivered.Add(int64(n))
					}
				}
			})
		}
		wg.Wait()
		r := copyResult{n: int(delivered.Load()), err: context.Cause(ctx), finished: time.Now()}
		for _, times := range results {
			r.times = append(r.times, times...)
		}
		done <- r
	}()
	return done
}

func TestHybridEarlyCopyFailure(t *testing.T) {
	result := make(chan copyResult, 1)
	if err := copyProgress(result); err != nil {
		t.Fatal(err)
	}
	want := errors.New("ack failed")
	result <- copyResult{err: want}
	if err := copyProgress(result); !errors.Is(err, want) {
		t.Fatal(err)
	}
	result <- copyResult{}
	if err := copyProgress(result); err == nil {
		t.Fatal("accepted premature completion")
	}
}

// copyProgress is called before each block while commands are still
// outstanding. Surface a failed subscriber before a later timeout
// can obscure the cause. The final drain consumes normal completion.
func copyProgress(result <-chan copyResult) error {
	select {
	case r := <-result:
		if r.err != nil {
			return r.err
		}
		return errors.New("subscriber finished before the final append block")
	default:
		return nil
	}
}
