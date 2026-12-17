//go:build denseprofile

package main

import (
	"fmt"
	"os"
	"slices"
	"sync/atomic"
	"testing"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestProfileSchedule(t *testing.T) {
	g := &gateway{typ: "cart", shards: 64}
	for _, layout := range []byte{'U', 'H', 'M'} {
		seen := map[string]bool{}
		for i, id := range profileIDs(g, 128, layout) {
			want := i % 64
			if layout == 'H' || layout == 'M' && want != 63 {
				want = 0
			}
			if seen[id] || g.shard(id) != want {
				t.Fatal(i, id)
			}
			seen[id] = true
		}
		if len(seen) != 128 {
			t.Fatal(len(seen))
		}
	}
	if percentile([]int64{4, 1, 2, 3}, 95) != 4 || percentile(nil, 99) != 0 {
		t.Fatal("nearest rank")
	}
}

func profileIDs(g *gateway, n int, layout byte) []string {
	wakeLayout := layout == 'Y' && os.Getenv("WAKE_MODE") != ""
	ids := make([]string, 0, n)
	for i := 0; len(ids) < n; i++ {
		id := fmt.Sprintf("c%09d", i)
		j := len(ids) % 64
		phase := layout
		if layout == 'X' || layout == 'Y' {
			phase = sequence(layout)[3*len(ids)/n]
		}
		if phase == 'H' || phase == 'M' && j != 63 {
			j = 0
		}
		if wakeLayout {
			j = wakeShard(len(ids), n/3)
		}
		if g.shard(id) == j {
			ids = append(ids, id)
		}
	}
	return ids
}

func percentile(samples []int64, p int) int64 {
	if len(samples) == 0 {
		return 0
	}
	slices.Sort(samples)
	return samples[(p*len(samples)+99)/100-1]
}

func TestProbeWaves(t *testing.T) {
	g, _ := pair(t, 64)
	g.windowed = true
	turn := new(atomic.Uint64)
	turn.Store(62)
	g.turns.Store("test", turn)
	id := profileIDs(g, 1, 'U')[0]
	if _, err := g.CommitDecision(t.Context(), decision(id, "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	var waves []int
	probe = func(_ string, _ int, n int) {
		if n > 0 {
			waves = append(waves, n)
		}
	}
	defer func() { probe = nil }()
	for i, want := range [][]int{{16}, {16, 112}} {
		waves = nil
		p, err := g.Pull(t.Context(), v.PullRequest_builder{Subscriber: "test"}.Build())
		if err != nil || !slices.Equal(waves, want) || len(p.GetRecords()) != 1-i {
			t.Fatal(waves, p, err)
		}
	}
}

func TestAdaptiveWaves(t *testing.T) {
	g, _ := pair(t, 64)
	g.adaptive = true
	turn := new(atomic.Uint64)
	g.turns.Store("test", turn)
	var waves []int
	probe = func(_ string, _ int, n int) {
		if n > 0 {
			waves = append(waves, n)
		}
	}
	defer func() { probe = nil }()
	req := v.PullRequest_builder{Subscriber: "test"}.Build()
	for i, id := range profileIDs(g, 9, 'U') {
		if _, err := g.CommitDecision(t.Context(), decision(id, "one", 0, 1)); err != nil {
			t.Fatal(err)
		}
		offset, want := 8, []int{16, 112}
		if i >= 4 {
			offset, want = 7, []int{128}
		}
		if i == 8 {
			want = []int{16}
		}
		turn.Store(uint64((i + 63 - offset) % 64))
		waves = nil
		p, err := g.Pull(t.Context(), req)
		if err != nil || !slices.Equal(waves, want) || len(p.GetRecords()) != 1 || p.GetRecords()[0].GetStreamId() != id {
			t.Fatal(i, waves, p, err)
		}
	}
}

func TestAdaptiveSchedule(t *testing.T) {
	g := &gateway{typ: "cart", shards: 64}
	for layout, sequence := range map[byte]string{'X': "UHU", 'Y': "HUH"} {
		seen := map[string]bool{}
		for i, id := range profileIDs(g, 192, layout) {
			want := i % 64
			if sequence[i/64] == 'H' {
				want = 0
			}
			if seen[id] || g.shard(id) != want {
				t.Fatal(layout, i, id)
			}
			seen[id] = true
		}
	}
}
