//go:build densesystem && hybridpropose

package main

import (
	"context"
	"testing"

	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
)

func TestHybridGatewayProcess(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, _ := pair(t, 4)
	a, b := startGateway(t, g), startGateway(t, g)
	one, two := proposalCommand(a.url), proposalCommand(b.url)
	first, err := one.Execute(context.WithValue(t.Context(), optin.Add{}, one), item("cart", "one", "item"))
	if err != nil || first.Version != 1 || first.Token == "" {
		t.Fatal(first, err)
	}
	replay, err := two.Execute(context.WithValue(t.Context(), optin.Add{}, two), item("cart", "one", "item"))
	if err != nil || first.Token != replay.Token || replay.Version != 1 || replay.State != 2 {
		t.Fatal(replay, err)
	}
	if got := a.finish(t); got != [3]int64{0, 0, 1} {
		t.Fatal(got)
	}
	next, err := two.Execute(context.WithValue(t.Context(), optin.Add{}, two), item("cart", "two", "item"))
	if err != nil || next.State != 4 || next.Version != 2 {
		t.Fatal(next, err)
	}
	if got := b.finish(t); got[2] < 2 {
		t.Fatal(got)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
}
