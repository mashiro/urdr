package coalesce_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mashiro/urdr/internal/coalesce"
)

func TestConcurrentWrites(t *testing.T) {
	for name, fail := range map[string]bool{"commit": false, "isolate": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				gate := make(chan struct{})
				var merged atomic.Int32
				conflict := errors.New("position moved")
				g := coalesce.New(time.Second, func(ctx context.Context, values []int) error {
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
		g := coalesce.New(time.Second, func(ctx context.Context, b []int) error {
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
