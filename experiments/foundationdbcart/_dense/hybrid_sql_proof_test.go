//go:build densesystem

package main

import (
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"testing"
)

func TestHybridSQLProof(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	db := systemDB(t)
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	var tokens []string
	for _, i := range []int{0, 1, 0} {
		version := 0
		if len(tokens) == 2 {
			version = 1
		}
		out, err := g.CommitDecision(ctx, hybridDecision(i, version))
		if err != nil {
			t.Fatal(err)
		}
		tokens = append(tokens, out.GetToken())
	}
	expected := func(i, after int) *v.DecidedEvent { return hybridDecision(i, after).GetEvents()[0] }
	for _, r := range []*historyReplica{newReplica(t, g, db), newCompactReplica(t, g, db)} {
		if n, err := r.copyPage(ctx); n != 3 || err != nil {
			t.Fatal(n, err)
		}
		verify := func() error { return r.verifySQL(ctx, 2, 1, tokens, expected) }
		if err := verify(); err != nil {
			t.Fatal(err)
		}
		wrong := append([]string(nil), tokens...)
		wrong[1] = tokens[0]
		if r.verifySQL(ctx, 2, 1, wrong, expected) == nil {
			t.Fatal("wrong creation position")
		}
		change := func(q string) {
			tag, err := db.Exec(ctx, q+" WHERE source=$1 AND stream='1'", r.sourceKey())
			if err != nil || tag.RowsAffected() != 1 {
				t.Fatal(tag, err)
			}
			if verify() == nil {
				t.Fatal("accepted", q)
			}
		}
		change("UPDATE " + r.table() + " SET body=decode('00','hex')")
		change("DELETE FROM " + r.table())
	}
}
