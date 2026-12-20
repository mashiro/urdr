//go:build fdb

package fdbcell

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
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

func TestLayoutRejects17(t *testing.T) {
	const file = "/tmp/4500.cluster"
	g, err := Open(file, "old-layout", "old-source", 2, "cart")
	if err != nil {
		t.Fatal(err)
	}
	layout, _, _ := binding(g.domain, g.source, g.types, g.shards)
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Set(layout, tuple.Tuple{17, g.source, g.shards, "cart"}.Pack())
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(file, g.domain, g.source, g.shards, "cart"); err == nil || err.Error() != "layout mismatch" {
		t.Fatalf("reopened layout 17: %v", err)
	}
}

func TestLayoutAuditLanePages(t *testing.T) {
	g, err := Open("/tmp/4500.cluster", "lane-pages", "lane-pages", 3, "cart")
	if err != nil {
		t.Fatal(err)
	}
	key := func(j, i int) fdb.Key {
		return tuple.Tuple{[]byte(g.domain), j, "lane", fmt.Sprintf("reader-%03d", i)}.Pack()
	}
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		for j := range g.shards {
			for i := 0; i <= auditLanePageSize; i++ {
				tx.Set(key(j, i), encode(lane{Generation: 1, Checkpoint: 1, Position: "bad"}))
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
