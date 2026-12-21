package fdbcell

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/fdbtest"
	"github.com/mashiro/urdr/store"
)

func TestDeleteTombstoneAudit(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func() *gateway {
		g, err := openCart("/tmp/4500.cluster", "delete-audit", "delete-audit")
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	ref := store.StreamRef{Type: "cart", ID: "gone"}
	j := g.shard(ref)
	r := v.DeleteStreamRequest_builder{StreamType: ref.Type, StreamId: ref.ID}.Build()
	var pos string
	for i := range 10 {
		out, err := g.CommitDecision(ctx, decision(ref.ID, string(rune('a'+i)), uint64(i*32), 32))
		if err != nil {
			t.Fatal(err)
		}
		pos = out.GetToken()
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	// Lose the caller after the durable mark, before rewriting the first page.
	if _, err := g.beginDelete(ctx, r); err != nil {
		t.Fatal(err)
	}
	g = open()
	if _, err := g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: pos}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal(err)
	}
	if got, err := g.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 1}.Build()); err != nil || len(got.GetRecords()) != 0 {
		t.Fatal(got, err)
	}
	if got, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "late"}.Build()); err != nil || len(got.GetRecords()) != 0 {
		t.Fatal(got, err)
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := g.DeleteStream(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := g.auditIncremental(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision(ref.ID, "again", 0, 1)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal(err)
	}
	stamp, err := g.stamp(j, pos)
	if err != nil {
		t.Fatal(err)
	}
	_, err = g.db.Transact(func(tx fdb.Transaction) (any, error) {
		k := g.key(j, "log", stamp)
		if !isTombstone(k, tx.Get(k).MustGet()) || tx.Get(g.key(j, "deleting")).MustGet() != nil {
			t.Fatal("unfinished deletion")
		}
		tx.Clear(k)
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Audit(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("missing tombstone: %v", err)
	}
}

func TestDeleteTupleBoundary(t *testing.T) {
	fdbtest.RequireClusters(t)
	g, err := openCart("/tmp/4500.cluster", "tuple-delete", "tuple-delete")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := g.CommitDecision(ctx, decision("x", "k", 0, 1)); err != nil {
		t.Fatal(err)
	}
	// Simulate a legacy snapshot on the same shard. In tuple encoding a
	// string containing NUL extends the packed bytes of its prefix.
	j := g.shard(store.StreamRef{Type: "cart", ID: "x"})
	neighbor := g.streamKeyAt(j, "snap", store.StreamRef{Type: "cart", ID: "x\x00y"}, "state")
	if _, err := g.db.Transact(func(tx fdb.Transaction) (any, error) { tx.Set(neighbor, []byte("keep")); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := g.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "x"}.Build()); err != nil {
		t.Fatal(err)
	}
	got, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return tx.Get(neighbor).Get() })
	if err != nil || string(got.([]byte)) != "keep" {
		t.Fatalf("neighbor after delete: %v %v", got, err)
	}
}
