//go:build fdb

package fdbcell

import (
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func TestDeleteTombstoneAudit(t *testing.T) {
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
