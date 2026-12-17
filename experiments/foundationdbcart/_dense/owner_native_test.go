//go:build ownernative

package main

import (
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// TestOwnerNative needs an empty disposable FDB cluster.
func TestOwnerNative(t *testing.T) {
	for _, mode := range []string{"direct", "group"} {
		t.Run(mode, func(t *testing.T) {
			domain, source := t.Name(), "source-"+t.Name()
			start := func() *gateway {
				g, err := openLayout(domain, "cart", source, 1, 7)
				if err != nil {
					t.Fatal(err)
				}
				return g
			}
			g, mover := start(), start()
			if _, err := open(domain, "cart", source, 1); err == nil {
				t.Fatal("unguarded open")
			}
			a, b := g.route("a"), g.route("b")
			if g.register(a) != nil || g.register(b) != nil {
				t.Fatal("setup")
			}
			probe := &interleave{Transactor: g.db, beforeCommit: func() {
				if err := mover.freeze(b); err != nil {
					t.Fatal(err)
				}
			}}
			g.db = probe
			r := decision("b", "first", 0, 1)
			if mode == "direct" {
				out, err := g.CommitDecision(t.Context(), r)
				if out != nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
					t.Fatal(out, err)
				}
			} else {
				for _, res := range g.commitGroup(0, []*v.CommitDecisionRequest{decision("a", "first", 0, 1), r}) {
					if res.out != nil || connect.CodeOf(res.err) != connect.CodeFailedPrecondition {
						t.Fatal(res)
					}
				}
			}
			if probe.attempts < 2 {
				t.Fatal("no conflict retry")
			}
			out, err := mover.CommitDecision(t.Context(), decision("a", "first", 0, 1))
			if err != nil || out.GetReplayed() || out.GetToken() != g.position(0, 1) {
				t.Fatal(out, err)
			}
		})
	}
}
