// Package coalesce groups concurrent, independently retryable writes.
package coalesce

import (
	"context"
	"sync"
	"time"
)

// Group runs up to two writes per key. Busy writers take the next queued
// requests together, without a timer or a permanent worker.
type Group[T any] struct {
	mu      sync.Mutex
	keys    map[string]*queue[T]
	timeout time.Duration
	write   func(context.Context, []T) error
}

type queue[T any] struct {
	running int
	pending []request[T]
}

type request[T any] struct {
	ctx   context.Context
	value T
	done  chan result[T]
}

type result[T any] struct {
	value T
	err   error
	retry bool
}

// New groups writes by key. Write can return results in place, one per
// input. It must be safe to repeat each input after an ambiguous commit.
func New[T any](timeout time.Duration, write func(context.Context, []T) error) *Group[T] {
	return &Group[T]{keys: make(map[string]*queue[T]), timeout: timeout, write: write}
}

// Do waits for commit. A failed shared write falls back to independent
// attempts so a conflict on one shard cannot fail another shard's write.
func (g *Group[T]) Do(ctx context.Context, key string, value T) (T, error) {
	if err := ctx.Err(); err != nil {
		return value, err
	}
	r := request[T]{ctx: ctx, value: value, done: make(chan result[T], 1)}
	g.mu.Lock()
	q := g.keys[key]
	if q == nil {
		q = &queue[T]{}
		g.keys[key] = q
	}
	q.pending = append(q.pending, r)
	if q.running < 2 {
		q.running++
		go g.run(key, q)
	}
	g.mu.Unlock()
	select {
	case <-ctx.Done():
		return value, ctx.Err()
	case out := <-r.done:
		if !out.retry {
			return out.value, out.err
		}
		single := []T{value}
		err := g.write(ctx, single)
		return single[0], err
	}
}

func (g *Group[T]) run(key string, q *queue[T]) {
	for {
		g.mu.Lock()
		if len(q.pending) == 0 {
			q.running--
			if q.running == 0 {
				delete(g.keys, key)
			}
			g.mu.Unlock()
			return
		}
		n := min(len(q.pending), 32)
		batch := q.pending[:n:n]
		q.pending = q.pending[n:]
		g.mu.Unlock()
		g.flush(batch)
	}
}

func (g *Group[T]) flush(batch []request[T]) {
	active := batch[:0]
	values := make([]T, 0, len(batch))
	for _, r := range batch {
		if r.ctx.Err() == nil {
			active = append(active, r)
			values = append(values, r.value)
		}
	}
	if len(active) == 0 {
		return
	}
	ctx := active[0].ctx
	if len(active) > 1 {
		// A single caller may leave while the others still need their writes.
		shared, cancel := context.WithTimeout(context.WithoutCancel(ctx), g.timeout)
		defer cancel()
		ctx = shared
	}
	err := g.write(ctx, values)
	for i, r := range active {
		r.done <- result[T]{value: values[i], err: err, retry: err != nil && len(active) > 1}
	}
}
