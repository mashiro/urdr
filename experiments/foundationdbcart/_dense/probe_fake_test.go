//go:build ownerfake

package main

import (
	"encoding/binary"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestOwnerStagedProbes(t *testing.T) {
	for _, tc := range []struct {
		shards int
		want   []int
	}{
		{1, []int{1}},
		{5, []int{2, 5}},
		{64, []int{2, 8, 64}},
	} {
		db := &ownerDB{allowSnapshot: true, data: map[string][]byte{}}
		g := &gateway{db: db, shards: tc.shards, now: time.Now, windowed: true, staged: true}
		turn := new(atomic.Uint64)
		turn.Store(uint64(tc.shards - 2))
		g.turns.Store("scan", turn)
		var waves []int
		seen := make(map[string]bool)
		db.observe = func(key string, wait bool) {
			if wait {
				if len(waves) == 0 || waves[len(waves)-1]*2 != len(seen) {
					waves = append(waves, len(seen)/2)
				}
				return
			}
			if seen[key] {
				t.Fatal("duplicate probe")
			}
			seen[key] = true
		}
		p, err := g.Pull(t.Context(), v.PullRequest_builder{Subscriber: "scan"}.Build())
		if err != nil || p.GetGrantId() != "" || !slices.Equal(waves, tc.want) {
			t.Fatalf("shards %d, got %v, want %v, err %v", tc.shards, waves, tc.want, err)
		}
		for j := range tc.shards {
			if !seen[string(g.key("counter", j))] || !seen[string(g.key("lane", "scan", j))] {
				t.Fatal("missing probe", j)
			}
		}
	}
}

func TestOwnerStagedAudit(t *testing.T) {
	g, db := fixture()
	g.generation, g.shards = 0, 64
	g.stamped, g.windowed, g.staged = true, true, true
	db.allowSnapshot = true
	audit := string(g.auditKey())
	db.data[audit] = binary.BigEndian.AppendUint64(nil, uint64(time.Now().Add(time.Minute).UnixNano()))
	var issued, waits int
	db.observe = func(key string, wait bool) {
		if !wait {
			issued++
			return
		}
		if waits == 0 && (key != audit || issued != 5) {
			t.Fatalf("first wait on %q after %d reads", key, issued)
		}
		waits++
	}
	db.before = func() {
		if waits != 129 {
			t.Fatalf("valid scan waited on %d reads", waits)
		}
		db.data[audit] = []byte("halt")
		issued, waits = 0, 0
	}
	p, err := g.Pull(t.Context(), v.PullRequest_builder{Subscriber: "scan"}.Build())
	if p != nil || connect.CodeOf(err) != connect.CodeDataLoss || len(db.attempts) != 2 || waits != 1 {
		t.Fatalf("halted scan returned %v, %v, attempts %d, waits %d", p, err, len(db.attempts), waits)
	}
	for _, tx := range db.attempts {
		if len(tx.Reads) != 1 || !tx.Reads[audit] || len(tx.Writes) != 0 {
			t.Fatal("unexpected conflicts or grant", tx.Reads, tx.Writes)
		}
	}
}
