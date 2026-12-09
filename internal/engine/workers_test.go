package engine

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/mashiro/urdr/store"
)

func TestWorkerAssignmentsRebalanceAndExcludeStoppedGroups(t *testing.T) {
	first := assignWorkers("totals", 8, []store.Worker{{ID: "a"}})
	for g := range 8 {
		if first[g] != "a" {
			t.Fatalf("group %d has no owner", g)
		}
	}
	members := []store.Worker{{ID: "a"}, {ID: "b"}}
	both := assignWorkers("totals", 8, members)
	counts := map[string]int{}
	for _, id := range both {
		counts[id]++
	}
	if counts["a"] == 0 || counts["b"] == 0 {
		t.Fatalf("no rebalance: %v", both)
	}
	if got := assignWorkers("totals", 8, []store.Worker{members[1], members[0]}); !reflect.DeepEqual(got, both) {
		t.Fatal("membership order changed ownership")
	}
	g := 0
	members[0].Disabled = []int{g}
	members[1].Disabled = nil
	if got := assignWorkers("totals", 8, members); got[g] != "b" {
		t.Fatalf("stopped group stayed with a: %v", got)
	}
	if got := assignWorkers("totals", 8, []store.Worker{{ID: "a"}}); !reflect.DeepEqual(got, first) {
		t.Fatal("departed worker left unowned groups")
	}
}

func TestReassignmentCancelsOnlyLostGroup(t *testing.T) {
	m := newMembershipState("a", 2)
	m.update(map[int]string{0: "a", 1: "b"})
	ctx, cancel, ok := m.claim(t.Context(), 0)
	if !ok {
		t.Fatal("owned group refused")
	}
	defer cancel()
	m.update(map[int]string{0: "b", 1: "a"})
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("lost group was not cancelled")
	}
	ended, stop := context.WithCancel(t.Context())
	stop()
	if _, cancel, ok := m.claim(ended, 0); ok {
		cancel()
		t.Fatal("cancelled claim succeeded")
	}
}
