//go:build densesystem

package main

import (
	"bytes"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func TestHybridShortKeys(t *testing.T) {
	t.Setenv("FDB_HYBRID", "1")
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_SMALL_HEAD", "1")
	t.Setenv("FDB_SHORT_KEYS", "1")
	g, peer := pair(t, 4)
	other, err := open(t.Name()+"\x00next", "cart", "second-"+t.Name(), 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range []string{"log", "directory", "head", "outcome", "counter", "lane"} {
		prefix := g.key(kind)
		old := tuple.Tuple{"dense", g.domain, g.source, kind}.Pack()
		if len(prefix) >= len(old) || prefix[0] == old[0] || !bytes.HasPrefix(peer.key(kind, "x"), prefix) || bytes.HasPrefix(other.key(kind, "x"), prefix) {
			t.Fatal(kind, prefix, old)
		}
	}
	ctx := t.Context()
	req := decision("same", "once", 0, 1)
	out, err := g.CommitDecision(ctx, req)
	if err != nil || out.GetReplayed() {
		t.Fatal(out, err)
	}
	second, err := other.CommitDecision(ctx, req)
	if err != nil || second.GetReplayed() || second.GetToken() == out.GetToken() {
		t.Fatal(second, err)
	}
	again, err := peer.CommitDecision(ctx, req)
	if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() {
		t.Fatal(again, err)
	}
	for _, a := range []*gateway{peer, other} {
		if err := a.auditLog(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := open(g.domain, "cart", "wrong-source", 4); err == nil {
		t.Fatal("rebound source")
	}
	t.Setenv("FDB_SHORT_KEYS", "0")
	if _, err := open(g.domain, "cart", g.source, 4); err == nil {
		t.Fatal("opened a shortened domain with old keys")
	}
}
