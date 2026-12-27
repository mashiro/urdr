package foundationdb

import (
	"bytes"
	"context"
	"sync"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

const sweepQueue = "unique-sweep"

// sweepPoll is a hint for the sweeps of this process only. A watch is relative
// to the transaction that read the queue. Any completion, including a watch
// error, forces another read.
type sweepPoll struct {
	mu    sync.Mutex
	watch fdb.FutureNil
}

func (q *sweepPoll) cancel() {
	if q.watch != nil {
		q.watch.Cancel()
		q.watch = nil
	}
}

// Close releases the watch of this gateway, not the shared database.
func (g *gateway) Close() error {
	g.sweep.mu.Lock()
	defer g.sweep.mu.Unlock()
	g.sweep.cancel()
	return nil
}

func (g *gateway) enqueueSweep(tx fdb.Transaction, o claimOwner, ns string) {
	tx.Set(g.key(0, sweepQueue, o.pack(), ns), []byte{1})
	tx.Add(g.key(0, "wake", sweepQueue), []byte{1, 0, 0, 0, 0, 0, 0, 0})
}

// releaseClaims marks a deleted stream, which supersedes every namespace. A
// stream without reverse entries needs neither the marker nor a cleanup job.
func (g *gateway) releaseClaims(tx fdb.Transaction, ref store.StreamRef) {
	tx.Set(g.streamKey("unique-generation", ref, ""), []byte{1})
	g.enqueueSweep(tx, claimOwner{ref, 0}, "")
}

// SweepUnique watches an empty queue at the same read version as the scan.
// Manual sweeps bypass the hint, even before a committed watch has fired.
func (g *gateway) SweepUnique(ctx context.Context, r *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q := &g.sweep
	q.mu.Lock()
	defer q.mu.Unlock()
	if r.GetPoll() && q.watch != nil && !q.watch.IsReady() {
		return &v.SweepUniqueResponse{}, nil
	}
	q.cancel()
	var watch fdb.FutureNil
	out, err := mutate(ctx, g, func(tx fdb.Transaction) (*v.SweepUniqueResponse, error) {
		watch = nil
		running := g.checkRunning(tx, 0)
		prefix := g.key(0, sweepQueue)
		rng, err := fdb.PrefixRange(prefix)
		if err != nil {
			return nil, err
		}
		rows := tx.GetRange(rng, fdb.RangeOptions{Limit: 1}).GetSliceOrPanic()
		if len(rows) == 0 {
			if r.GetPoll() {
				watch = tx.Watch(g.key(0, "wake", sweepQueue))
			}
			return &v.SweepUniqueResponse{}, nil
		}
		if err := running(); err != nil {
			return nil, err
		}
		job := rows[0].Key
		fields, err := tuple.Unpack(job[len(prefix):])
		if err != nil || len(fields) != 2 {
			return nil, gap()
		}
		raw, _ := fields[0].([]byte)
		ns, ok := fields[1].(string)
		o, err := unpackOwner(raw)
		if err != nil || !ok {
			return nil, gap()
		}
		if err := g.sweepClaims(tx, job, o, ns); err != nil {
			return nil, err
		}
		return v.SweepUniqueResponse_builder{Progress: true}.Build(), nil
	})
	if err == nil {
		q.watch = watch
	}
	return out, err
}

// Each page removes its reverse rows in the same transaction as the
// matching forward rows. The first remaining row is the restart cursor.
func (g *gateway) sweepClaims(tx fdb.Transaction, job fdb.Key, o claimOwner, ns string) error {
	rng := tupleChildren(g.ownerPrefix(o, ns))
	rows := tx.GetRange(rng, fdb.RangeOptions{Limit: cellatomic.SweepSize}).GetSliceOrPanic()
	type candidate struct {
		key      fdb.Key
		expected []byte
		result   fdb.FutureByteSlice
	}
	prefix := g.streamKey("owner", o.ref)
	claims := make([]candidate, len(rows))
	for i, row := range rows {
		fields, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || (len(fields) != 2 && len(fields) != 3) {
			return gap()
		}
		owner := claimOwner{ref: o.ref}
		if len(fields) == 3 {
			owner.generation, _ = fields[0].(int64)
			if owner.generation <= 0 {
				return gap()
			}
			fields = fields[1:]
		}
		namespace, _ := fields[0].(string)
		value, _ := fields[1].(string)
		if namespace == "" || value == "" {
			return gap()
		}
		k := g.uniqueKey(namespace, value)
		claims[i] = candidate{k, owner.pack(), tx.Get(k)}
	}
	for i, c := range claims {
		if bytes.Equal(c.result.MustGet(), c.expected) {
			tx.Clear(c.key)
		}
		tx.Clear(rows[i].Key)
	}
	if len(rows) < cellatomic.SweepSize {
		tx.Clear(job)
	}
	return nil
}
