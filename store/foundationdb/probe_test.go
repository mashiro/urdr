package foundationdb

import (
	"crypto/rand"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

func TestBusyLaneProbes(t *testing.T) {
	fdbtest.RequireClusters(t)
	const shards = 64
	name := rand.Text()
	g, err := openGateway("/tmp/4500.cluster", name, name, shards)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	ctx := t.Context()
	id := "cart1"
	shard := g.shard(store.StreamRef{Type: "cart", ID: id})
	if _, err := g.CommitDecision(ctx, decision(id, "key", 0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	c := new(laneCursor)
	g.turns.Store("reader", c)
	check := func(want int) {
		t.Helper()
		if got := c.initialProbes(shards); got != want {
			t.Fatalf("initial probes = %d shards, want %d", got, want)
		}
	}
	pull := func(start int) *v.PullResponse {
		t.Helper()
		c.turn.Store(uint64((start + shards - 1) % shards))
		p, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "reader"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	check(shards)
	first := pull(shard)
	if len(first.GetRecords()) != 1 {
		t.Fatal("expected first shard to be available")
	}
	check(1)
	// A busy first shard can become unavailable. Do not skip the others.
	if _, err := g.Ack(ctx, v.AckRequest_builder{Subscriber: "reader", GrantId: first.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision(id, "next", 1, 1)); err != nil {
		t.Fatal(err)
	}
	next := pull((shard + 1) % shards)
	if len(next.GetRecords()) != 1 || next.GetRecords()[0].GetVersion() != 2 {
		t.Fatal("missed the last shard after wrapping around", next)
	}
	check(shards)
	if p := pull(shard); p.GetGrantId() != "" {
		t.Fatal("granted an active lane twice")
	}
	check(shards)
}
