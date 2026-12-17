//go:build densesystem

package main

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestHybridStampedGroup(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, other := pair(t, 1)
	ctx := t.Context()
	group := func(reqs ...*v.CommitDecisionRequest) groupResults {
		jobs := make([]*job, len(reqs))
		for i, r := range reqs {
			jobs[i] = &job{ctx: ctx, r: r, size: 1}
		}
		return g.commitBatch(0, jobs)
	}
	a, b := decision("a", "1", 0, 2), decision("b", "1", 0, 3)
	x := group(a, decision("empty", "1", 0, 0), b)
	for _, res := range x {
		if res.err != nil {
			t.Fatal(res.err)
		}
	}
	first, err := g.stamp(0, x[0].out.GetToken())
	if err != nil || first.UserVersion != 1 || x[1].out.GetToken() != "" {
		t.Fatal(first, x, err)
	}
	last, err := g.stamp(0, x[2].out.GetToken())
	if err != nil || last.UserVersion != 4 || last.TransactionVersion != first.TransactionVersion {
		t.Fatal(last, err)
	}
	y := group(a, decision("b", "2", 0, 1), decision("c", "1", 0, 1))
	if y[0].err != nil || !y[0].out.GetReplayed() || y[0].out.GetToken() != x[0].out.GetToken() || connect.CodeOf(y[1].err) != connect.CodeAborted || y[2].err != nil || y[2].out.GetToken() == "" {
		t.Fatal(y)
	}
	for _, r := range []*v.CommitDecisionRequest{a, b} {
		got, err := other.CommitDecision(ctx, r)
		if err != nil || !got.GetReplayed() {
			t.Fatal(got, err)
		}
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	p, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "all"}.Build())
	if err != nil || len(p.GetRecords()) != 6 || p.GetRecords()[4].GetPosition() != x[2].out.GetToken() {
		t.Fatal(p, err)
	}
	if _, err := g.Ack(ctx, v.AckRequest_builder{Subscriber: "all", GrantId: p.GetGrantId()}.Build()); err != nil {
		t.Fatal(err)
	}
}

func TestHybridConcurrentGroups(t *testing.T) {
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, _ := pair(t, 1)
	q := newBatcher(g, 32)
	q.split = true
	defer q.close()
	ready := make(chan struct{}, 2)
	gate := make(chan struct{})
	q.observe = func(_ []*job) { ready <- struct{}{}; <-gate }
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var replies []chan answer
	for _, id := range []string{"a", "b"} {
		ch, err := q.enqueue(ctx, decision(id, "1", 0, 1))
		if err != nil {
			close(gate)
			t.Fatal(err)
		}
		replies = append(replies, ch)
	}
	for range replies {
		select {
		case <-ready:
		case <-ctx.Done():
			close(gate)
			t.Fatal("same shard blocked across independent streams")
		}
	}
	close(gate)
	for _, reply := range replies {
		r := <-reply
		if r.err != nil || r.out.GetToken() == "" {
			t.Fatal(r)
		}
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}
