package engine

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/mashiro/urdr/store"
)

// projectBatches combines queued lease groups in this process. Leases still
// determine placement; the database transaction remains the correctness boundary.
// An idle group starts immediately, while groups arriving during that transaction
// share the next bounded batch. A cancelled lease cancels the entire shared transaction.
type projectBatches struct {
	mu      sync.Mutex
	wg      sync.WaitGroup
	pending []projectRequest
	running bool
	advance func(context.Context, []int16, store.AdvanceFunc) (int, bool, error)
	apply   store.AdvanceFunc
}

type projectRequest struct {
	ctx     context.Context
	shards  []int16
	refresh func() []int16
	result  chan projectResult
}
type projectResult struct {
	shards []int16
	n      int
	more   bool
	err    error
}

func (b *projectBatches) submit(ctx context.Context, shards []int16, refresh func() []int16) projectResult {
	if err := ctx.Err(); err != nil {
		return projectResult{err: err}
	}
	r := projectRequest{ctx: ctx, shards: slices.Clone(shards), result: make(chan projectResult, 1)}
	b.mu.Lock()
	if b.running {
		r.refresh = refresh
	}
	b.pending = append(b.pending, r)
	if !b.running {
		b.running = true
		b.wg.Go(b.run)
	}
	b.mu.Unlock()
	select {
	case result := <-r.result:
		return result
	case <-ctx.Done():
		return projectResult{err: ctx.Err()}
	}
}

func (b *projectBatches) run() {
	for {
		b.mu.Lock()
		if len(b.pending) == 0 {
			b.running = false
			b.pending = nil
			b.mu.Unlock()
			return
		}
		size, end := 0, 0
		for end < len(b.pending) {
			r := &b.pending[end]
			// Other shards in this group can fall behind while the previous
			// transaction runs. Include them before sizing the next batch.
			if r.refresh != nil {
				r.shards = r.refresh()
			}
			next := len(r.shards)
			if end > 0 && size+next > BatchSize {
				break
			}
			size += next
			end++
		}
		requests := slices.Clone(b.pending[:end])
		clear(b.pending[:end])
		b.pending = b.pending[end:]
		b.mu.Unlock()
		active := requests[:0]
		var shards []int16
		for _, r := range requests {
			if r.ctx.Err() != nil {
				continue
			}
			active = append(active, r)
			shards = append(shards, r.shards...)
		}
		if len(active) == 0 {
			continue
		}
		slices.Sort(shards)
		shards = slices.Compact(shards)
		ctx, cancel := context.WithCancel(active[0].ctx)
		stops := make([]func() bool, 0, len(active))
		for _, r := range active {
			stops = append(stops, context.AfterFunc(r.ctx, cancel))
		}
		counts := make(map[int16]int, len(shards))
		n, more, err := b.advance(ctx, shards, func(ctx context.Context, tx store.Tx, records []store.Record, version *store.ProjectionVersion) error {
			clear(counts)
			for _, r := range records {
				counts[r.Shard]++
			}
			if err := b.apply(ctx, tx, records, version); err != nil {
				return shardFailure(records, err)
			}
			return nil
		})
		if n == 0 {
			clear(counts)
		}
		for _, stop := range stops {
			stop()
		}
		cancel()
		for _, r := range active {
			// more is of all the batch's shards: a request whose own shards
			// had no more may be told of some, and looks once again.
			result := projectResult{shards: r.shards, more: more, err: err}
			if err == nil {
				for _, sh := range r.shards {
					result.n += counts[sh]
				}
			}
			r.result <- result
		}
	}
}

// shardFailure preserves the original failing event when isolating a shared
// batch. Replaying its handler first could report a new error on an earlier
// event. Prefix replay uses a shard-local index.
func shardFailure(records []store.Record, err error) error {
	var failure ApplyError
	if !errors.As(err, &failure) || failure.Run > 1 {
		return err
	}
	failure.Index = 0
	for _, rec := range records {
		if rec.Key() == failure.Key {
			break
		}
		if rec.Shard == failure.Key.Shard {
			failure.Index++
		}
	}
	return failure
}
