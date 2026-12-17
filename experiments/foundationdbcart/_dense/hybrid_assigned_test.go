//go:build densesystem

package main

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridAssignedPull(t *testing.T) {
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	g, peer := pair(t, 4)
	ctx := t.Context()
	now := time.Now()
	g.now = func() time.Time { return now }
	peer.now = g.now
	out, err := g.CommitDecision(ctx, decision("target", "one", 0, 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	req := v.PullRequest_builder{Subscriber: "worker"}.Build()
	j := g.shard("target")
	if p, err := g.pull(ctx, req, (j+1)%4); err != nil || len(p.GetRecords()) != 0 {
		t.Fatal(p, err)
	}
	if _, err := g.pull(ctx, req, 4); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	p, err := g.pull(ctx, req, j)
	if err != nil || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(p, err)
	}
	if q, err := peer.Pull(ctx, req); err != nil || len(q.GetRecords()) != 0 {
		t.Fatal(q, err)
	}
	now = now.Add(lease + 2*skew)
	q, err := peer.Pull(ctx, req)
	if err != nil || len(q.GetRecords()) != 1 || q.GetRecords()[0].GetPosition() != out.GetToken() {
		t.Fatal(q, err)
	}
	ack := func(p *v.PullResponse) error {
		_, err := peer.Ack(ctx, v.AckRequest_builder{Subscriber: "worker", GrantId: p.GetGrantId()}.Build())
		return err
	}
	if err := ack(p); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if err := ack(q); err != nil {
		t.Fatal(err)
	}
	if p, err := g.pull(ctx, req, j); err != nil || len(p.GetRecords()) != 0 {
		t.Fatal(p, err)
	}
}
