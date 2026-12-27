package foundationdb

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

func TestLayoutShardPrefix(t *testing.T) {
	g := &gateway{domain: "shop", shards: 64}
	ref := store.StreamRef{Type: "cart", ID: "42"}
	j := g.shard(ref)
	for _, kind := range []string{"head", "snap", "directory", "outcome"} {
		key := g.streamKey(kind, ref, "suffix")
		want := tuple.Tuple{[]byte(g.domain), j, kind, ref.Type, ref.ID, "suffix"}.Pack()
		if !bytes.Equal(key, want) {
			t.Errorf("%s key = %x, want %x", kind, []byte(key), want)
		}
	}
	if key, want := g.outcomeExpiryKey(j, 42, ref, "cmd"), (tuple.Tuple{[]byte(g.domain), j, "outcome_exp", 42, ref.Type, ref.ID, "cmd"}).Pack(); !bytes.Equal(key, want) {
		t.Errorf("expiry key = %x, want %x", []byte(key), want)
	}
}

func TestLayoutRejectsOlderBindings(t *testing.T) {
	fdbtest.RequireClusters(t)
	const file = "/tmp/4500.cluster"
	g, err := openGateway(file, "old-layout", "old-source", 2)
	if err != nil {
		t.Fatal(err)
	}
	layout, _, _ := binding(g.domain, g.source, g.shards)
	for _, version := range []int{18, 20, 21, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60} {
		_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
			tx.Set(layout, tuple.Tuple{version, g.source, g.shards}.Pack())
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := openGateway(file, g.domain, g.source, g.shards); err == nil || err.Error() != "layout mismatch" {
			t.Fatalf("reopened layout %d: %v", version, err)
		}
	}
}

func TestLayoutAuditLanePages(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openGateway("/tmp/4500.cluster", "lane-pages", "lane-pages", 3)
	if err != nil {
		t.Fatal(err)
	}
	key := func(j, i int) fdb.Key {
		return tuple.Tuple{[]byte(g.domain), j, "lane", fmt.Sprintf("reader-%03d", i)}.Pack()
	}
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		for j := range g.shards {
			for i := 0; i <= auditLanePageSize; i++ {
				tx.Set(key(j, i), encodeLane(lane{Generation: 1, Checkpoint: 1, Position: "bad"}))
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Audit(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, err = g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		for j := range g.shards {
			for _, i := range []int{0, auditLanePageSize - 1, auditLanePageSize} {
				l, e := readLane(tx.Get(key(j, i)).MustGet())
				if e != nil || !l.Halted {
					return nil, fmt.Errorf("shard %d lane %d: %+v, %v", j, i, l, e)
				}
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A lookup needs both keys, but no intermediate tuple backing arrays.
func TestDecisionKeyPacking(t *testing.T) {
	g := &gateway{domain: "shop", shards: 64}
	ref := store.StreamRef{Type: "cart", ID: "cart12345678"}
	id := "app/once"
	j := g.shard(ref)
	var head, outcome, wantHead, wantOutcome fdb.Key
	direct := testing.AllocsPerRun(100, func() {
		wantHead = tuple.Tuple{[]byte(g.domain), j, "head", ref.Type, ref.ID}.Pack()
		wantOutcome = tuple.Tuple{[]byte(g.domain), j, "outcome", ref.Type, ref.ID, id}.Pack()
	})
	got := testing.AllocsPerRun(100, func() {
		head = g.streamKey("head", ref)
		outcome = g.streamKey("outcome", ref, id)
	})
	if !bytes.Equal(head, wantHead) || !bytes.Equal(outcome, wantOutcome) {
		t.Fatal("decision key layout changed")
	}
	if got > direct {
		t.Fatalf("head and outcome keys used %g allocations, direct packing used %g", got, direct)
	}
}
