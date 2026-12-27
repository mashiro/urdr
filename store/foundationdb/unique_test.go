package foundationdb

import (
	"crypto/rand"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

// pollCounter counts the transactions of a gateway.
type pollCounter struct {
	fdb.Transactor
	n atomic.Int64
}

func (c *pollCounter) ReadTransact(f func(fdb.ReadTransaction) (any, error)) (any, error) {
	c.n.Add(1)
	return c.Transactor.ReadTransact(f)
}

func (c *pollCounter) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	c.n.Add(1)
	return c.Transactor.Transact(f)
}

// Observe the real conflict sets before commit. Snapshot reads (the
// audit flag) are intentionally absent from the read conflict set.
type claimCounts struct {
	*pollCounter
	reads, writes int
}

func (db *claimCounts) Transact(f func(fdb.Transaction) (any, error)) (any, error) {
	return db.pollCounter.Transact(func(tx fdb.Transaction) (any, error) {
		out, err := f(tx)
		if err != nil {
			return nil, err
		}
		count := func(kind string) int {
			rng, e := fdb.PrefixRange([]byte("\xff\xff/transaction/" + kind + "_conflict_range/"))
			if e != nil {
				panic(e)
			}
			rows := tx.GetRange(rng, fdb.RangeOptions{}).GetSliceOrPanic()
			// One boundary at each end of a disjoint range.
			return len(rows) / 2
		}
		db.reads = count("read")
		db.writes = count("write")
		return out, nil
	})
}

func TestUniqueOperationCounts(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	g, err := openCart("/tmp/4500.cluster", name, name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	counts := &claimCounts{pollCounter: &pollCounter{Transactor: g.db}}
	g.db = counts
	if _, err := g.CommitDecision(ctx, decision("plain", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	// It reads the head and the control record of its shard.
	t.Log("plain", counts.n.Load(), counts.reads, counts.writes)
	if counts.n.Load() != 1 || counts.reads != 2 || counts.writes != 4 {
		t.Errorf("plain commit: %d transactions %d read ranges %d write ranges", counts.n.Load(), counts.reads, counts.writes)
	}
	// The pair shares an outcome. Each stream has a head, a log entry, a shard
	// counter and the control record of its shard.
	counts.n.Store(0)
	if _, err := g.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("a", "pair", 0, 1), decision("b", "pair", 0, 1)}}.Build()); err != nil {
		t.Fatal(err)
	}
	t.Log("pair", counts.n.Load(), counts.reads, counts.writes)
	if counts.n.Load() != 1 || counts.reads != 5 || counts.writes != 7 {
		t.Errorf("pair commit: %d transactions %d read ranges %d write ranges", counts.n.Load(), counts.reads, counts.writes)
	}
}

func TestUniqueSweepRestart(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	name := rand.Text()
	g, err := openCart("/tmp/4500.cluster", name, name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = g.Close() }()
	counts := &pollCounter{Transactor: g.db}
	g.db = counts
	poll := func() bool {
		out, err := g.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return out.GetProgress()
	}
	if poll() {
		t.Fatal("unexpected cleanup")
	}
	counts.n.Store(0)
	for range 100 {
		if poll() {
			t.Fatal("unexpected cleanup")
		}
	}
	if counts.n.Load() != 0 {
		t.Fatal("idle sweep transactions", counts.n.Load())
	}
	other, err := openCart("/tmp/4500.cluster", name, name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	change := func(w *gateway, id string, ver uint64, claims []string, release bool) error {
		_, err := w.CommitAtomic(ctx, v.CommitAtomicRequest_builder{
			Decisions: []*v.CommitDecisionRequest{decision(id, strconv.FormatUint(ver, 10), ver, 1)},
			Uniques:   []*v.UniqueChange{v.UniqueChange_builder{Namespace: "sku", Claim: claims, ReleaseAll: release}.Build()},
		}.Build())
		return err
	}
	var values []string
	for i := range 3 * cellatomic.SweepSize {
		values = append(values, strconv.Itoa(i))
	}
	if err := change(other, "one", 0, values, false); err != nil {
		t.Fatal(err)
	}
	if err := change(other, "one", 1, nil, true); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); !poll(); {
		if time.Now().After(deadline) {
			t.Fatal("watch did not wake")
		}
		time.Sleep(time.Millisecond)
	}
	left := func(w *gateway) int {
		n, err := w.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			rng, e := fdb.PrefixRange(g.key(0, sweepQueue))
			if e != nil {
				return nil, e
			}
			jobs := len(tx.GetRange(rng, fdb.RangeOptions{}).GetSliceOrPanic())
			rng, e = fdb.PrefixRange(g.streamKey("owner", store.StreamRef{Type: "cart", ID: "one"}))
			if e != nil {
				return nil, e
			}
			n := len(tx.GetRange(rng, fdb.RangeOptions{}).GetSliceOrPanic())
			if (n == 0) != (jobs == 0) {
				return -1, nil
			}
			return n, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return n.(int)
	}
	if n := left(other); n != 2*cellatomic.SweepSize {
		t.Fatal("remaining after first page", n)
	}
	// Resume from another handle. Commit the new owner's claim between
	// the next sweep's reads and its commit to force a conflict.
	race := &beforeGrant{Transactor: other.db, action: func() error { return change(g, "two", 0, values, false) }}
	other.db = race
	if _, err := other.SweepUnique(ctx, &v.SweepUniqueRequest{}); err != nil {
		t.Fatal(err)
	}
	if race.attempts < 2 || left(other) != 0 {
		t.Fatal("sweep did not retry", race.attempts)
	}
	res, err := other.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: "sku", Value: "88"}.Build())
	if err != nil || res.GetStreamId() != "two" {
		t.Fatal(res, err)
	}
}
