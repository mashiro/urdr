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
	behind  []int16
	// caught are the positions on the shards asked for that the follower
	// has nothing left on, unless it is paused.
	caught map[int16]uint64
	err    error
}
type progressRequest struct {
	ctx    context.Context
	keys   []store.EventKey
	shards []int16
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
	result := p.request(ctx, name, progressRequest{ctx: ctx, keys: slices.Clone(keys), read: read})
	return result.reached, result.err
}

// behind shares fresh progress snapshots with other workers and token waiters.
// Unknown shards are omitted, just as they are by Store.BehindShards.
// caught are the follower's positions on the shards it has nothing left on.
func (p *progressReads) behind(ctx context.Context, name string, shards []int16, read progressReader) (behind []int16, caught map[int16]uint64, err error) {
	result := p.request(ctx, name, progressRequest{ctx: ctx, shards: slices.Clone(shards), read: read})
	return result.behind, result.caught, result.err
}

func (p *progressReads) request(ctx context.Context, name string, r progressRequest) progressResult {
	if err := ctx.Err(); err != nil {
		return progressResult{err: err}
	}
	r.result = make(chan progressResult, 1)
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
		return result
	case <-ctx.Done():
		return progressResult{err: ctx.Err()}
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
			shards = append(shards, r.shards...)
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
			r.result <- r.evaluate(byShard, err)
		}
	}
}

// evaluate answers one request from the shared snapshot. A missing shard
// is omitted from a worker's progress but invalidates a token naming it.
func (r progressRequest) evaluate(byShard map[int16]store.FollowerPosition, err error) progressResult {
	if err != nil {
		return progressResult{err: err}
	}
	result := progressResult{reached: true}
	for _, shard := range r.shards {
		pos, ok := byShard[shard]
		switch {
		case !ok:
		case pos.Head > pos.Seq:
			result.behind = append(result.behind, shard)
		case pos.Head == pos.Seq && !pos.Paused:
			if result.caught == nil {
				result.caught = map[int16]uint64{}
			}
			result.caught[shard] = pos.Seq
		}
	}
	for _, k := range r.keys {
		if k.Seq == 0 {
			continue
		}
		pos, ok := byShard[k.Shard]
		if !ok || k.Seq > pos.Head {
			return progressResult{err: store.ErrUnknownPosition}
		}
		if k.Seq > pos.Seq {
			result.reached = false
		}
	}
	return result
}
