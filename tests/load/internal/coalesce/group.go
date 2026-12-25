// Package coalesce groups concurrent, independently retryable writes.
package coalesce

import (
	"context"
	"runtime"
	"sync"
	"time"
)

// Limits controls concurrent writes per key. Zero Writers follows the Go
// CPU budget. MaxConns is the capacity of this destination's pool.
type Limits struct {
	Writers  int
	MaxConns int32
}

func (l Limits) writers() int {
	n := l.Writers
	if n == 0 {
		// Keep enough concurrent requests queued to form a useful batch.
		// The eight-CPU load test used two writers per destination.
		n = 1 + (runtime.GOMAXPROCS(0)-1)/4
	}
	return min(n, int(l.MaxConns))
}

// Group bounds concurrent writes per key. Busy writers take the next queued
// requests together, without a timer or a permanent worker.
type Group[T any] struct {
	mu      sync.Mutex
	keys    map[string]*queue[T]
	limits  Limits
	timeout time.Duration
	write   func(context.Context, []T) error
}

type queue[T any] struct {
	running, limit   int
	pending, retries []request[T]
}

type request[T any] struct {
	ctx   context.Context
	value T
	done  chan result[T]
}

type result[T any] struct {
	value T
	err   error
}

// New groups writes by key. Write can return results in place, one per
// input. It must be safe to repeat each input after an ambiguous commit.
func New[T any](timeout time.Duration, limits Limits, write func(context.Context, []T) error) *Group[T] {
	if limits.Writers < 0 || limits.MaxConns < 1 {
		panic("coalesce: invalid writer limits")
	}
	return &Group[T]{limits: limits, keys: make(map[string]*queue[T]), timeout: timeout, write: write}
}

// Do waits for commit. A failed shared write falls back to independent
// attempts so a conflict on one shard cannot fail another shard's write.
func (g *Group[T]) Do(ctx context.Context, key string, value T) (T, error) {
	if err := ctx.Err(); err != nil {
		return value, err
	}
	r := request[T]{ctx: ctx, value: value, done: make(chan result[T], 1)}
	limit := g.limits.writers()
	g.mu.Lock()
	q := g.keys[key]
	if q == nil {
		q = &queue[T]{}
		g.keys[key] = q
	}
	q.pending = append(q.pending, r)
	q.limit = limit
	if q.running < q.limit {
		q.running++
		go g.run(key, q)
	}
	g.mu.Unlock()
	select {
	case <-ctx.Done():
		return value, ctx.Err()
	case out := <-r.done:
		return out.value, out.err
	}
}

func (g *Group[T]) run(key string, q *queue[T]) {
	var failed []request[T]
	for {
		g.mu.Lock()
		q.retries = append(q.retries, failed...)
		if q.running > q.limit || (len(q.pending) == 0 && len(q.retries) == 0) {
			q.running--
			if q.running == 0 {
				delete(g.keys, key)
			}
			g.mu.Unlock()
			return
		}
		batch := q.take()
		g.mu.Unlock()
		failed = g.flush(batch)
	}
}

// take keeps retries separate without letting them bypass the writer limit.
func (q *queue[T]) take() []request[T] {
	if len(q.retries) > 0 {
		single := q.retries[:1:1]
		q.retries = q.retries[1:]
		return single
	}
	n := min(len(q.pending), 32)
	batch := q.pending[:n:n]
	q.pending = q.pending[n:]
	return batch
}

func (g *Group[T]) flush(batch []request[T]) []request[T] {
	active := batch[:0]
	values := make([]T, 0, len(batch))
	for _, r := range batch {
		if r.ctx.Err() == nil {
			active = append(active, r)
			values = append(values, r.value)
		}
	}
	if len(active) == 0 {
		return nil
	}
	ctx := active[0].ctx
	if len(active) > 1 {
		// A single caller may leave while the others still need their writes.
		shared, cancel := context.WithTimeout(context.WithoutCancel(ctx), g.timeout)
		defer cancel()
		ctx = shared
	}
	err := g.write(ctx, values)
	if err != nil && len(active) > 1 {
		return active
	}
	for i, r := range active {
		r.done <- result[T]{value: values[i], err: err}
	}
	return nil
}
