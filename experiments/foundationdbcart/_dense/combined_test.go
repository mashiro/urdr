package main

import (
	"context"
	"fmt"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

type readCounts struct {
	*gateway
	lookups, histories, commits atomic.Int32
	lose                        atomic.Bool
	observeWrite                func(*writeClock, *v.CommitDecisionResponse, error)
}

func (g *readCounts) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	g.lookups.Add(1)
	return g.gateway.LookupDecision(ctx, r)
}

func (g *readCounts) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	g.histories.Add(1)
	return g.gateway.ReadHistory(ctx, r)
}

func (g *readCounts) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	g.commits.Add(1)
	var c *writeClock
	if g.observeWrite != nil {
		c = new(writeClock)
		ctx = context.WithValue(ctx, writeClockKey{}, c)
	}
	out, err := g.gateway.CommitDecision(ctx, r)
	if c != nil {
		g.observeWrite(c, out, err)
	}
	if err == nil && g.lose.Swap(false) {
		return nil, connect.NewError(connect.CodeUnavailable, "lost reply")
	}
	return out, err
}

func TestCombinedRead(t *testing.T) { checkCombinedRead(t) }

func checkCombinedRead(t *testing.T) {
	a, _ := pair(t, store.DefaultShards)
	g := &readCounts{gateway: a}
	srv := httptest.NewServer(handler(g))
	defer srv.Close()
	check := func(lookup, history, commit int32) {
		t.Helper()
		l, h, c := g.lookups.Swap(0), g.histories.Swap(0), g.commits.Swap(0)
		if l != lookup || h != history || c != commit {
			t.Errorf("lookup/history/commit: got %d/%d/%d, want %d/%d/%d", l, h, c, lookup, history, commit)
		}
	}
	ctx := t.Context()
	cmd := command(srv.URL)
	first, err := cmd.Execute(ctx, item("A", "first", "sku"))
	if err != nil || first.State != 2 || first.Version != 1 {
		t.Fatal(first, err)
	}
	check(1, 0, 1)
	cold, err := command(srv.URL).Execute(ctx, item("A", "second", "sku"))
	if err != nil || cold.State != 4 || cold.Version != 2 {
		t.Fatal(cold, err)
	}
	check(1, 0, 1)
	again, err := cmd.Execute(ctx, item("A", "first", "sku"))
	if err != nil || again.Token != first.Token || again.State != 2 {
		t.Fatal(again, err)
	}
	check(1, 1, 0)
	if _, err = cmd.Execute(ctx, item("A", "first", "other")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	check(1, 0, 0)
	g.lose.Store(true)
	lost, err := cmd.Execute(ctx, item("B", "once", "sku"))
	if err != nil || lost.State != 2 || lost.Version != 1 {
		t.Fatal(lost, err)
	}
	check(2, 1, 1)
	for i := 2; i < pageSize+1; i++ {
		if _, err := cmd.Execute(ctx, item("A", fmt.Sprint(i), "sku")); err != nil {
			t.Fatal(err)
		}
	}
	check(pageSize-1, 0, pageSize-1)
	paged, err := command(srv.URL).Execute(ctx, item("A", "last", "sku"))
	if err != nil || paged.Version != pageSize+2 || paged.State != 2*(pageSize+2) {
		t.Fatal(paged, err)
	}
	check(1, 1, 1)
}
