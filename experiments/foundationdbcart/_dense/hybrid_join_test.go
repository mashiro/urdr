//go:build densesystem

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

func TestHybridAuditJoin(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	g, peer := pair(t, 4)
	seen := map[int]bool{}
	for i := 0; len(seen) < 4 && i < 256; i++ {
		id := fmt.Sprint(i)
		j := g.shard(id)
		if seen[j] {
			continue
		}
		if _, err := g.CommitDecision(t.Context(), decision(id, "first", 0, 1)); err != nil {
			t.Fatal(err)
		}
		seen[j] = true
	}
	if len(seen) != 4 {
		t.Fatal(seen)
	}
	entered := make(chan struct{}, 4)
	ctx, release := context.WithTimeout(t.Context(), 3*time.Second)
	defer release()
	g.auditPause = func() { entered <- struct{}{}; <-ctx.Done() }
	done := make(chan error, 1)
	go func() { done <- g.auditTogether() }()
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("shards did not overlap")
		}
	}
	fence := func() error {
		_, err := peer.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return nil, peer.audited(tx) })
		return err
	}
	if fence() == nil {
		t.Fatal("early renewal")
	}
	release()
	if err := <-done; err != nil || fence() != nil {
		t.Fatal(err)
	}
	g.auditPause = nil
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Clear(g.key("counter", 2)); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if g.auditTogether() == nil || fence() == nil {
		t.Fatal("damaged shard renewed fence")
	}
}

// auditTogether is for post-load verification in the four-shard trial.
// Keep the original start time and publish nothing until all shards pass.
func (g *gateway) auditTogether() error {
	start := g.now()
	done := make(chan error, g.shards)
	for j := range g.shards {
		go func() { done <- g.auditShard(j) }()
	}
	var first error
	for range g.shards {
		if err := <-done; err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return first
	}
	return g.publishAudit(start)
}
