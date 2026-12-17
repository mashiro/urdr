//go:build densesystem

package main

import (
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestHybridCompactCopy(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	db := systemDB(t)
	r := newCompactReplica(t, g, db)
	r.bulk = true
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("x", "first", 0, 3)); err != nil {
		t.Fatal(err)
	}
	p, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: r.name}.Build())
	if err != nil || len(p.GetRecords()) != 3 {
		t.Fatal(p, err)
	}
	rows := p.GetRecords()
	if err := r.save(ctx, rows[1:2]); err != nil {
		t.Fatal(err)
	}
	bad := proto.CloneOf(rows[1])
	bad.GetEvent().SetData([]byte("bad"))
	if err := r.save(ctx, []*v.ClusterRecord{rows[0], bad, rows[2]}); err == nil {
		t.Fatal("changed duplicate")
	}
	if got := r.read(ctx, "x", 0, 3); len(got) != 1 || !proto.Equal(got[2], rows[1]) {
		t.Fatal("partial commit", got)
	}
	for range 2 {
		if err := r.save(ctx, rows); err != nil {
			t.Fatal(err)
		}
	}
	reopened := newCompactReplica(t, g, db)
	if got := reopened.read(ctx, "x", 0, 3); len(got) != 3 || !proto.Equal(got[3], rows[2]) {
		t.Fatal(got)
	}
	other, err := open(t.Name()+"-other", "cart", "other-"+t.Name(), 1)
	if err != nil {
		t.Fatal(err)
	}
	foreign := newCompactReplica(t, other, db)
	if err := foreign.save(ctx, rows); err == nil {
		t.Fatal("accepted foreign position")
	}
	if got := foreign.read(ctx, "x", 0, 3); len(got) != 0 {
		t.Fatal(got)
	}
}
