package foundationdb

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/tokens"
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
		pos = tokens.End(t, out.GetToken())
	}
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	// Lose the caller after the durable mark, before rewriting the first page.
	if _, err := g.beginDelete(ctx, cellatomic.Ref(r), g.checkDelete(r)); err != nil {
		t.Fatal(err)
	}
	g = open()
	if _, err := g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: pos}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatal(err)
	}
	if got, err := g.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 1}.Build()); err != nil || len(got.GetRecords()) != 0 {
		t.Fatal(got, err)
	}
	if got, err := pullGrant(ctx, g, "late"); err != nil || len(got.GetRecords()) != 0 {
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

func TestDeleteResumesStepSweep(t *testing.T) {
	fdbtest.RequireClusters(t)
	ctx := t.Context()
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", "delete-steps", "delete-steps", 1)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	g := open()
	commit := func(id string) string {
		out, err := g.CommitDecision(ctx, decision(id, "add", 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		return tokens.End(t, out.GetToken())
	}
	gone, live := commit("gone"), commit("live")
	// Leave one live step at the page boundary and one more step to erase.
	var changes []*v.StateChange
	for i := range deletePage - 1 {
		key := cellstate.StepPrefix("a", gone) + fmt.Sprintf("%03d", i)
		changes = append(changes, cellstate.Put(key, "erase", 0))
	}
	keep := cellstate.StepPrefix("b", live) + "receipt"
	last := cellstate.StepPrefix("c", gone) + "receipt"
	changes = append(changes, cellstate.Put(keep, "keep", 0), cellstate.Put(last, "erase", 0))
	if _, err := g.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: changes}.Build()); err != nil {
		t.Fatal(err)
	}
	req := v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "gone"}.Build()
	if _, err := g.beginDelete(ctx, cellatomic.Ref(req), g.checkDelete(req)); err != nil {
		t.Fatal(err)
	}
	// Interrupt DeleteStream after the event and the first page of steps.
	for range 2 {
		done, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
			d, err := g.pendingDelete(tx, 0)
			if err != nil || d == nil {
				return nil, err
			}
			return g.sweepDelete(tx, 0, d)
		})
		if err != nil || done != false {
			t.Fatalf("sweep = %v, %v, want more steps", done, err)
		}
	}
	g = open()
	pending := func() *deletion {
		t.Helper()
		d, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*deletion, error) {
			return g.pendingDelete(tx, 0)
		})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if d := pending(); d == nil || d.StepAfter != keep || d.After != 1 {
		t.Fatalf("saved cursor = %+v, want to resume after %q", d, keep)
	}
	if _, err := g.DeleteStream(ctx, req); err != nil {
		t.Fatal(err)
	}
	if d := pending(); d != nil {
		t.Fatalf("unfinished deletion = %+v", d)
	}
	page, err := g.ScanState(ctx, v.ScanStateRequest_builder{Prefix: "step/", Limit: deletePage + 1}.Build())
	if err != nil || len(page.GetEntries()) != 1 || page.GetEntries()[0].GetKey() != keep || string(page.GetEntries()[0].GetValue()) != `"keep"` {
		t.Fatalf("remaining steps = %v, %v, want only the live receipt", page, err)
	}
	if _, err := g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: gone}.Build()); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("deleted event = %v, want NotFound", err)
	}
	if ev, err := g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: live}.Build()); err != nil || ev.GetRecord().GetStreamId() != "live" {
		t.Fatalf("live event = %v, %v", ev, err)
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
