//go:build densesystem && hybridpropose

package main

import (
	"errors"
	"fmt"
	"os/exec"
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

// TestHybridIsolation keeps both shops on one test database to expose
// accidental key or token reuse even when local cart IDs are identical.
func TestHybridIsolation(t *testing.T) {
	for _, name := range []string{"FDB_HYBRID", "FDB_STAMPED", "FDB_RANGE_AUDIT", "FDB_HEAD_PROBE", "HYBRID_PACKET", "HYBRID_LINES", "HYBRID_BINARY"} {
		t.Setenv(name, "1")
	}
	ctx := t.Context()
	db := systemDB(t)
	left, _ := shopPair(t, 1, "0")
	right, _ := shopPair(t, 1, "1")
	if left.source == right.source || left.domain == right.domain {
		t.Fatal("identical shop identities")
	}
	a, b := startAppChild(t, left), startAppChild(t, right)
	add := func(child *childGateway, i int) string {
		t.Helper()
		r, err := ingressClient(t, child.url).AddItem(ctx, item("0", fmt.Sprint(i), lineSKUs[i%3]))
		if err != nil || r.GetVersion() != uint64(i+1) || r.GetToken() == "" {
			t.Fatal(i, r, err)
		}
		return r.GetToken()
	}
	first := add(a, 0)
	if err := a.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var exit *exec.ExitError
	if err := a.cmd.Wait(); !errors.As(err, &exit) || exit.Exited() {
		t.Fatal("expected process signal", err)
	}
	a.in = nil
	check := func(g *gateway, tokens []string, foreign string) {
		t.Helper()
		if err := g.auditLog(); err != nil {
			t.Fatal(err)
		}
		r := newCompactReplica(t, g, db)
		r.bulk = true
		for n := 0; n < len(tokens); {
			count, err := r.copyPage(ctx)
			if err != nil || count == 0 {
				t.Fatal(count, err)
			}
			n += count
		}
		if err := r.verifySQL(ctx, 1, 1, tokens, func(_, after int) *v.DecidedEvent {
			e, err := proto.Marshal(load.ItemAdded_builder{Sku: lineSKUs[after%3], Quantity: 2}.CartEvent())
			if err != nil {
				t.Fatal(err)
			}
			return v.DecidedEvent_builder{EventCase: "item_added", Data: e}.Build()
		}); err != nil {
			t.Fatal(err)
		}
		wait := v.PassedRequest_builder{Subscriber: r.name, Token: tokens[len(tokens)-1]}.Build()
		if p, err := g.Passed(ctx, wait); err != nil || !p.GetPassed() {
			t.Fatal(p, err)
		}
		wait.SetToken(foreign)
		if p, err := g.Passed(ctx, wait); connect.CodeOf(err) != connect.CodeInvalidArgument || p.GetPassed() {
			t.Fatal("foreign progress", p, err)
		}
	}
	var other []string
	for i := range 64 {
		other = append(other, add(b, i))
	}
	check(right, other, first)
	restored := startAppChild(t, left)
	if add(restored, 0) != first {
		t.Fatal("lost original outcome")
	}
	check(left, []string{first, add(restored, 1)}, other[0])
	restored.finish(t)
	b.finish(t)
}
