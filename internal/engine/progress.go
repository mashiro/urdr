package engine

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

type progressReader func(context.Context, string, []int16) ([]store.FollowerPosition, error)
type progressResult struct {
	reached bool
	err     error
}
type progressRequest struct {
	ctx    context.Context
	keys   []store.EventKey
	read   progressReader
	result chan progressResult
}

// progressReads combines queued reads, without retaining snapshots. A request
// arriving after a query starts must use a later snapshot, including after reset.
type progressReads struct {
	mu      sync.Mutex
	pending map[string][]progressRequest
}

func (p *progressReads) reached(ctx context.Context, name string, keys []store.EventKey, read progressReader) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	r := progressRequest{ctx: ctx, keys: slices.Clone(keys), read: read, result: make(chan progressResult, 1)}
	p.mu.Lock()
	if p.pending == nil {
		p.pending = map[string][]progressRequest{}
	}
	_, running := p.pending[name]
	p.pending[name] = append(p.pending[name], r)
	if !running {
		go p.run(name)
	}
	p.mu.Unlock()
	select {
	case result := <-r.result:
		return result.reached, result.err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

func (p *progressReads) run(name string) {
	// Start an idle read immediately. Requests queued while it is in flight
	// share the next read, never a snapshot that predates their arrival.
	for {
		p.mu.Lock()
		batch := p.pending[name]
		if len(batch) == 0 {
			delete(p.pending, name)
			p.mu.Unlock()
			return
		}
		p.pending[name] = nil
		p.mu.Unlock()
		active := batch[:0]
		shards := []int16{}
		for _, r := range batch {
			if r.ctx.Err() != nil {
				continue
			}
			active = append(active, r)
			for _, k := range r.keys {
				if k.Seq != 0 {
					shards = append(shards, k.Shard)
				}
			}
		}
		if len(active) == 0 {
			continue
		}
		slices.Sort(shards)
		shards = slices.Compact(shards)
		// One caller's cancellation must not cancel the shared query. The timeout
		// bounds abandoned queries even when every caller has gone away.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(active[0].ctx), 2*time.Second)
		positions, err := active[0].read(ctx, name, shards)
		cancel()
		byShard := make(map[int16]store.FollowerPosition, len(positions))
		for _, pos := range positions {
			byShard[pos.Shard] = pos
		}
		for _, r := range active {
			result := progressResult{reached: err == nil, err: err}
			if err == nil {
				for _, k := range r.keys {
					if k.Seq == 0 {
						continue
					}
					pos, ok := byShard[k.Shard]
					if !ok || k.Seq > pos.Head {
						result = progressResult{err: store.ErrUnknownPosition}
						break
					}
					if k.Seq > pos.Seq {
						result.reached = false
					}
				}
			}
			r.result <- result
		}
	}
}
