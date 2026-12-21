package coalesce_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/tests/load/internal/coalesce"
)

func TestConcurrentWrites(t *testing.T) {
	for name, fail := range map[string]bool{"commit": false, "isolate": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				gate := make(chan struct{})
				var merged atomic.Int32
				conflict := errors.New("position moved")
				g := coalesce.New(time.Second, coalesce.Limits{Writers: 2, MaxConns: 8}, func(ctx context.Context, values []int) error {
					if values[0] < 0 {
						<-gate
					}
					if len(values) > 1 {
						merged.Add(1)
					}
					for i, v := range values {
						if fail && v == 2 {
							return conflict
						}
						values[i] = v * 10
					}
					return nil
				})
				for _, v := range []int{-1, -2} {
					go func() { _, _ = g.Do(ctx, "index", v) }()
					synctest.Wait()
				}
				for _, v := range []int{1, 2, 3} {
					go func() {
						got, err := g.Do(ctx, "index", v)
						if fail && v == 2 {
							if !errors.Is(err, conflict) {
								t.Errorf("conflict = %v", err)
							}
						} else if err != nil || got != v*10 {
							t.Errorf("write %d = %d, %v", v, got, err)
						}
					}()
				}
				synctest.Wait()
				if got, err := g.Do(ctx, "other", 4); err != nil || got != 40 {
					t.Fatalf("independent key = %d,%v", got, err)
				}
				close(gate)
				synctest.Wait()
				if got := merged.Load(); got != 1 {
					t.Fatalf("merged calls = %d, want 1", got)
				}
			})
		})
	}
}

// Canceling a queued request must not write it. Canceling one participant
// during a shared commit must not interrupt the other participants.
func TestCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		gate, finish := make(chan struct{}), make(chan struct{})
		g := coalesce.New(time.Second, coalesce.Limits{Writers: 2, MaxConns: 8}, func(ctx context.Context, b []int) error {
			if b[0] < 0 {
				<-gate
				return nil
			}
			if len(b) != 2 || b[0] != 1 || b[1] != 2 {
				t.Errorf("shared batch = %v", b)
			}
			<-finish
			return ctx.Err()
		})
		submit := func(ctx context.Context, n int) <-chan error {
			done := make(chan error, 1)
			go func() { _, err := g.Do(ctx, "index", n); done <- err }()
			synctest.Wait()
			return done
		}
		submit(ctx, -1)
		submit(ctx, -2)
		queued, cancelQueued := context.WithCancel(ctx)
		left := submit(queued, 0)
		cancelQueued()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued = %v", err)
		}
		active, cancelActive := context.WithCancel(ctx)
		first := submit(active, 1)
		second := submit(ctx, 2)
		close(gate)
		synctest.Wait()
		cancelActive()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("active = %v", err)
		}
		close(finish)
		if err := <-second; err != nil {
			t.Fatal(err)
		}
	})
}

func TestWriterLimits(t *testing.T) {
	for _, tc := range []struct{ procs, fixed, conns, want int }{
		{1, 0, 64, 1}, {4, 0, 64, 1}, {5, 0, 64, 2}, {8, 0, 64, 2}, {16, 0, 64, 4}, {32, 0, 3, 3},
		{1, 3, 64, 3}, {32, 1, 64, 1}, {8, 4, 2, 2},
	} {
		t.Run(fmt.Sprintf("cpu%d/fixed%d/pool%d", tc.procs, tc.fixed, tc.conns), func(t *testing.T) {
			old := runtime.GOMAXPROCS(tc.procs)
			defer runtime.GOMAXPROCS(old)
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				var started atomic.Int32
				g := coalesce.New(time.Second, coalesce.Limits{Writers: tc.fixed, MaxConns: int32(tc.conns)}, func(context.Context, []int) error {
					started.Add(1)
					<-gate
					return nil
				})
				for i := range tc.want + 2 {
					go func() { _, _ = g.Do(t.Context(), "a", i) }()
					synctest.Wait()
				}
				got := int(started.Load())
				close(gate)
				if got != tc.want {
					t.Fatalf("started %d writers, want %d", got, tc.want)
				}
			})
		})
	}
}

func TestFailedBatchRespectsWriterLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, retry := make(chan struct{}), make(chan struct{})
		var retries atomic.Int32
		g := coalesce.New(time.Second, coalesce.Limits{Writers: 1, MaxConns: 8}, func(ctx context.Context, b []int) error {
			if b[0] == 0 {
				<-start
				return nil
			}
			if len(b) > 1 {
				return errors.New("split")
			}
			retries.Add(1)
			<-retry
			return nil
		})
		for i := range 4 {
			go func() {
				if _, err := g.Do(t.Context(), "a", i); err != nil {
					t.Error(err)
				}
			}()
			synctest.Wait()
		}
		close(start)
		synctest.Wait()
		if got := retries.Load(); got != 1 {
			t.Errorf("concurrent retries = %d, want 1", got)
		}
		close(retry)
		synctest.Wait()
		if got := retries.Load(); got != 3 {
			t.Errorf("retries = %d, want 3", got)
		}
	})
}

func TestAutoWritersFollowCPUChangesOnABusyKey(t *testing.T) {
	old := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(old)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var calls atomic.Int32
		g := coalesce.New(time.Second, coalesce.Limits{MaxConns: 8}, func(context.Context, []int) error {
			calls.Add(1)
			<-release
			return nil
		})
		submit := func(n int) {
			go func() { _, _ = g.Do(t.Context(), "index", n) }()
			synctest.Wait()
		}
		submit(1)
		runtime.GOMAXPROCS(8)
		submit(2)
		if got := calls.Load(); got != 2 {
			close(release)
			t.Fatalf("after growing: %d calls, want 2", got)
		}
		runtime.GOMAXPROCS(4)
		submit(3)
		release <- struct{}{}
		synctest.Wait()
		if got := calls.Load(); got != 2 {
			t.Errorf("after shrinking: %d calls before the last writer finished, want 2", got)
		}
		close(release)
		synctest.Wait()
		if got := calls.Load(); got != 3 {
			t.Errorf("completed %d calls, want 3", got)
		}
	})
}
