//go:build densesystem

package main

import (
	"testing"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestHybridSharedCopy(t *testing.T) {
	for _, key := range []string{"FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "FDB_HYBRID"} {
		t.Setenv(key, "1")
	}
	g, peer := pair(t, 2)
	ctx := t.Context()
	db := systemDB(t)
	r := newCompactReplica(t, g, db)
	r.bulk = true
	a, b := "a", "b"
	for g.shard(a) == g.shard(b) {
		b += "b"
	}
	var tokens []string
	for _, id := range []string{a, b} {
		out, err := g.CommitDecision(ctx, decision(id, "one", 0, 1))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, out.GetToken())
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	pages := make([][]*v.ClusterRecord, 2)
	for i := range pages {
		p, err := g.pull(ctx, v.PullRequest_builder{Subscriber: r.name}.Build(), i)
		if err != nil || len(p.GetRecords()) != 1 {
			t.Fatal(p, err)
		}
		pages[i] = p.GetRecords()
	}
	if err := r.savePages(ctx, pages); err != nil {
		t.Fatal(err)
	}
	bad := proto.Clone(pages[0][0]).(*v.ClusterRecord)
	bad.GetEvent().SetData([]byte("wrong"))
	if err := r.savePages(ctx, [][]*v.ClusterRecord{{bad}, pages[1]}); err == nil {
		t.Fatal("accepted a different decision")
	}
	for _, token := range tokens {
		p, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: r.name, Token: token}.Build())
		if err != nil || p.GetPassed() {
			t.Fatal("SQL commit advanced the grant", p, err)
		}
	}
	peer.now = func() time.Time { return time.Now().Add(lease + 2*skew) }
	retry := newCompactReplica(t, peer, db)
	retry.bulk = true
	retry.groupCopies(1)
	for i := range pages {
		if n, err := retry.copyFrom(ctx, i, nil); err != nil || n != 1 {
			t.Fatal(n, err)
		}
	}
	for _, token := range tokens {
		p, err := peer.Passed(ctx, v.PassedRequest_builder{Subscriber: r.name, Token: token}.Build())
		if err != nil || !p.GetPassed() {
			t.Fatal(p, err)
		}
	}
}
