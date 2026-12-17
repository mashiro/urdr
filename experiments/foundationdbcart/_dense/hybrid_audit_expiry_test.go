//go:build densesystem

package main

import (
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridAuditExpiryReason(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_HEAD_PROBE", "FDB_STAMPED", "FDB_RANGE_AUDIT"} {
		t.Setenv(name, "1")
	}
	g, _ := pair(t, 1)
	ctx := t.Context()
	start := time.Now()
	now := start
	g.now = func() time.Time { return now }
	req := v.PullRequest_builder{Subscriber: "copy"}.Build()
	if _, err := g.Pull(ctx, req); connect.CodeOf(err) != connect.CodeDataLoss || strings.Contains(err.Error(), "expired") {
		t.Fatal("absent audit", err)
	}
	if _, err := g.CommitDecision(ctx, decision("cart", "id", 0, 1)); err != nil {
		t.Fatal(err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	now = start.Add(auditLifetime - time.Millisecond)
	p, err := g.Pull(ctx, req)
	if err != nil || len(p.GetRecords()) != 1 {
		t.Fatal(p, err)
	}
	ack := v.AckRequest_builder{Subscriber: "copy", GrantId: p.GetGrantId()}.Build()
	now = start.Add(auditLifetime)
	if _, err := g.ack(ctx, ack, true); connect.CodeOf(err) != connect.CodeDataLoss || !strings.Contains(err.Error(), "audit expired") {
		t.Fatal("deadline", err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Ack(ctx, ack); err != nil {
		t.Fatal("expired audit advanced the grant", err)
	}
}
