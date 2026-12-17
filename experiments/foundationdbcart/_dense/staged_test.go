package main

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestStampedStagedLastShard(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 64)
	a.windowed, a.staged = true, true
	ctx := t.Context()
	out, err := b.CommitDecision(ctx, decision("last", "first", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.auditLog(); err != nil {
		t.Fatal(err)
	}
	// The next scan begins just beyond the only shard with work.
	turn := new(atomic.Uint64)
	turn.Store(uint64(a.shard("last")))
	a.turns.Store("scan", turn)
	req := v.PullRequest_builder{Subscriber: "scan"}.Build()
	p, err := a.Pull(ctx, req)
	if err != nil || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(p, err)
	}
	if _, err := b.Ack(ctx, v.AckRequest_builder{Subscriber: "scan", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	if p, err := a.Pull(ctx, req); err != nil || p.GetGrantId() != "" {
		t.Fatal(p, err)
	}
}

func TestStampedPacedAudit(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	for _, req := range []*v.CommitDecisionRequest{
		decision("stream", "full", 0, 256),
		decision("stream", "tail", 256, 1),
	} {
		if _, err := b.CommitDecision(t.Context(), req); err != nil {
			t.Fatal(err)
		}
	}
	pages := 0
	a.auditPause = func() { pages++ }
	if err := a.auditLog(); err != nil || pages != 2 {
		t.Fatal(pages, err)
	}
	_, err := b.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.Clear(b.key("history", "stream", 257))
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.auditLog(); err == nil {
		t.Fatal("missing tail copy passed the paced audit")
	}
	if _, err := b.Pull(t.Context(), v.PullRequest_builder{Subscriber: "scan"}.Build()); err == nil {
		t.Fatal("delivery continued after failed audit")
	}
}

func BenchmarkIdlePull(b *testing.B) {
	b.Setenv("FDB_STAMPED", "1")
	g, err := open("idle", "cart", "idle-source", 2)
	if err != nil {
		b.Fatal(err)
	}
	g.windowed, g.staged = true, true
	if err := g.auditLog(); err != nil {
		b.Fatal(err)
	}
	r := v.PullRequest_builder{Subscriber: "scan"}.Build()
	ctx := b.Context()
	for b.Loop() {
		p, err := g.Pull(ctx, r)
		if err != nil || p == nil || p.GetGrantId() != "" || len(p.GetRecords()) != 0 {
			b.Fatal(p, err)
		}
	}
}

func TestStampedAuditSchedule(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 2)
	start := time.Now()
	now := start
	a.now = func() time.Time { return now }
	b.now = a.now
	ctx := t.Context()
	if _, err := a.CommitDecision(ctx, decision("scheduled", "once", 0, 1)); err != nil {
		t.Fatal(err)
	}
	// Advance the clock during the scan, after it fixes the renewal deadline.
	a.auditPause = func() { now = start.Add(65 * time.Second) }
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "scan"}.Build()
	now = now.Add(auditDelay(now.Sub(start)))
	next := now
	if !now.Add(7 * time.Second).Before(start.Add(90 * time.Second)) {
		t.Fatal("next scan misses deadline", now.Sub(start))
	}
	a.auditPause = func() { now = now.Add(7 * time.Second) }
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	now = start.Add(90 * time.Second)
	p, err := b.Pull(ctx, req)
	if err != nil || len(p.GetRecords()) != 1 {
		t.Fatal(p, err)
	}
	if _, err := a.Ack(ctx, v.AckRequest_builder{Subscriber: "scan", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
	now = next.Add(90 * time.Second)
	if p, err := b.Pull(ctx, req); p != nil || err == nil {
		t.Fatal("expired audit allowed delivery", p, err)
	}
}

func TestStampedAuditDelay(t *testing.T) {
	for _, tc := range []struct{ scan, pause time.Duration }{
		{1, 30}, {15, 30}, {26, 19}, {30, 15}, {45, 0}, {60, 0}, {65, 0}, {100, 0},
	} {
		if got := auditDelay(tc.scan * time.Second); got != tc.pause*time.Second {
			t.Errorf("after %ds scan got %v pause", tc.scan, got)
		}
	}
}

// TestStampedAckDuringRenewal submits a fresh grant across the last 100 ms
// of a second scan. No renewal is visible until the scan succeeds.
func TestStampedAckDuringRenewal(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	a, b := pair(t, 1)
	ctx := t.Context()
	start := time.Now()
	now := start
	a.now = func() time.Time { return now }
	b.now = a.now
	if _, err := a.CommitDecision(ctx, decision("first", "once", 0, 1)); err != nil {
		t.Fatal(err)
	}
	a.auditPause = func() { now = start.Add(26_140_564 * time.Microsecond) }
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(auditDelay(now.Sub(start)))
	next := now
	pull := func(name string) *v.AckRequest {
		p, err := b.Pull(ctx, v.PullRequest_builder{Subscriber: name}.Build())
		if err != nil || len(p.GetRecords()) != 1 {
			t.Fatal(p, err)
		}
		return v.AckRequest_builder{Subscriber: name, GrantId: p.GetGrantId()}.Build()
	}
	now = next.Add(33_900_686*time.Microsecond - 100*time.Millisecond)
	grant := pull("live")
	now = now.Add(100 * time.Millisecond)
	if _, err := b.Ack(ctx, grant); err != nil {
		t.Fatalf("ACK before next renewal at %v: %v", now.Sub(start), err)
	}
	// Withhold renewal and check the unchanged deadline on another grant.
	now = start.Add(auditLifetime - time.Millisecond)
	grant = pull("expired")
	now = start.Add(auditLifetime)
	if _, err := b.Ack(ctx, grant); err == nil {
		t.Fatal("accepted ACK after audit expiry")
	}
	a.auditPause = nil
	if err := a.auditLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Ack(ctx, grant); err != nil {
		t.Fatal("rejected ACK consumed the grant", err)
	}
}
