package routing_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/mashiro/urdr/routing"
)

type directory struct {
	mu     sync.Mutex
	routes map[string]string
	down   bool
}

func (d *directory) ResolveRoute(_ context.Context, domain, key, candidate string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return "", errors.New("directory unavailable")
	}
	k := domain + "/" + key
	if owner := d.routes[k]; owner != "" {
		return owner, nil
	}
	d.routes[k] = candidate
	return candidate, nil
}
func TestAddingCellsNeverMovesExistingPartitions(t *testing.T) {
	d := &directory{routes: map[string]string{}}
	one := routing.New(d, "orders", map[string]string{"a": "endpoint-a"})
	if got, err := one.Resolve(t.Context(), "existing"); err != nil || got != "endpoint-a" {
		t.Fatalf("%q %v", got, err)
	}
	two := routing.New(d, "orders", map[string]string{"a": "endpoint-a", "b": "endpoint-b"})
	if got, err := two.Resolve(t.Context(), "existing"); err != nil || got != "endpoint-a" {
		t.Fatalf("moved: %q %v", got, err)
	}
	// An unavailable directory does not interrupt cached, immutable placements.
	d.down = true
	if got, err := two.Resolve(t.Context(), "existing"); err != nil || got != "endpoint-a" {
		t.Fatalf("cached: %q %v", got, err)
	}
	if _, err := two.Resolve(t.Context(), "unknown"); err == nil {
		t.Fatal("invented a placement during outage")
	}
	d.down = false
	missing := routing.New(d, "orders", map[string]string{"b": "endpoint-b"})
	if _, err := missing.Resolve(t.Context(), "existing"); err == nil {
		t.Fatal("silently relocated missing cell")
	}
}

func TestAtomicBindingRejectsCrossCellBeforeCalling(t *testing.T) {
	d := &directory{routes: map[string]string{"accounts/a": "left", "accounts/b": "right", "accounts/c": "left"}}
	r := routing.New(d, "accounts", map[string]string{"left": "L", "right": "R"})
	type request struct{ from, to string }
	calls := 0
	send := routing.BindAtomic(r, func(q request) string { return q.from }, func(q request) string { return q.to }, func(_ string, _ context.Context, _ request) (string, error) { calls++; return "done", nil })
	if _, err := send(t.Context(), request{"a", "b"}); !errors.Is(err, routing.ErrCrossCell) || calls != 0 {
		t.Fatalf("cross-cell write: calls=%d err=%v", calls, err)
	}
	if got, err := send(t.Context(), request{"a", "c"}); err != nil || got != "done" || calls != 1 {
		t.Fatalf("same-cell: %q %v calls=%d", got, err, calls)
	}
}
