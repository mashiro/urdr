//go:build ownerfake

package main

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func retryTicket(t *testing.T, p *v.PullResponse) grant {
	t.Helper()
	var x grant
	if err := json.Unmarshal([]byte(p.GetGrantId()), &x); err != nil {
		t.Fatal(err)
	}
	return x
}

func replaceExpired(t *testing.T, g *gateway, clock *time.Time, old *v.PullResponse) *v.PullResponse {
	t.Helper()
	x := retryTicket(t, old)
	name := x.Subscriber
	edited := x
	edited.End--
	checkAck(t, g, name, string(encode(edited)), connect.CodeAborted)
	takeBatch(t, g, name, 0)
	*clock = x.Expires.Add(-skew)
	checkAck(t, g, name, old.GetGrantId(), connect.CodeAborted)
	*clock = x.Expires.Add(skew - time.Nanosecond)
	takeBatch(t, g, name, 0)
	*clock = x.Expires.Add(skew)
	p := takeBatch(t, g, name, 1)
	y := retryTicket(t, p)
	if y.Generation != x.Generation+1 || y.Nonce == "" || y.Nonce == x.Nonce ||
		y.After != x.After || y.End != x.After+1 || !y.Expires.Equal(clock.Add(lease)) ||
		!proto.Equal(p.GetRecords()[0], old.GetRecords()[0]) {
		t.Fatal(x, y)
	}
	wrongNonce, wrongGeneration := y, y
	wrongNonce.Nonce = x.Nonce
	wrongGeneration.Generation = x.Generation
	for _, stale := range []grant{x, edited, wrongNonce, wrongGeneration} {
		checkAck(t, g, name, string(encode(stale)), connect.CodeAborted)
	}
	waitFor(t, g, name, g.position(0, 1), false)
	return p
}

func TestOwnerGrantRetry(t *testing.T) {
	ctx := t.Context()
	a, b, ca, cb := oppositeMoves(t)
	a.singleOnExpiry, b.singleOnExpiry = true, true
	app := &projectionFile{path: t.TempDir() + "/projection"}
	deliver := func(g *gateway, name string, p *v.PullResponse) {
		t.Helper()
		if err := app.deliver(ctx, g, name, p); err != nil {
			t.Fatal(err)
		}
	}
	blocked := func(g *gateway, name string) *v.PullResponse {
		t.Helper()
		p := takeBatch(t, g, name, 2)
		if err := app.deliver(ctx, g, name, p); !errors.Is(err, errPredecessor) {
			t.Fatal(err)
		}
		return p
	}
	state := func(name string, n int) projectionState {
		t.Helper()
		all, err := app.read()
		if err != nil || len(all[name].Receipts) != n {
			t.Fatal(all, err)
		}
		return all[name]
	}
	oldA, oldB := blocked(a, "view"), blocked(b, "view")
	state("view", 0)
	firstA, firstB := replaceExpired(t, a, ca, oldA), replaceExpired(t, b, cb, oldB)
	deliver(a, "view", firstA)
	state("view", 1)
	waitFor(t, a, "view", a.position(0, 1), true)
	waitFor(t, a, "view", a.position(0, 2), false)
	deliver(b, "view", firstB)
	for _, g := range []*gateway{a, b} {
		deliver(g, "view", takeBatch(t, g, "view", 1))
		waitFor(t, g, "view", g.position(0, 2), true)
		waitFor(t, g, "late", g.position(0, 1), false)
	}
	want := state("view", 4)
	if len(want.Effects) != 2 || !slices.Equal(want.Effects["a"], []string{a.position(0, 1), b.position(0, 2)}) || !slices.Equal(want.Effects["z"], []string{b.position(0, 1), a.position(0, 2)}) {
		t.Fatal(want)
	}

	// An expired B worker finishes both effects after replacement, before its new worker.
	oldA, oldB = blocked(a, "late"), blocked(b, "late")
	firstA, firstB = replaceExpired(t, a, ca, oldA), replaceExpired(t, b, cb, oldB)
	deliver(a, "late", firstA)
	if err := app.deliver(ctx, b, "late", oldB); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	state("late", 3)
	// A's old worker sees an exact overlap and commits the missing suffix. Lose its Ack.
	if err := app.apply(a, "late", oldA); err != nil {
		t.Fatal(err)
	}
	app = &projectionFile{path: app.path}
	if !reflect.DeepEqual(state("late", 4), want) {
		t.Fatal("late effects")
	}
	checkAck(t, a, "late", oldA.GetGrantId(), connect.CodeAborted)
	waitFor(t, a, "late", a.position(0, 2), false)
	bad := proto.CloneOf(firstB)
	bad.GetRecords()[0].GetEvent().SetData([]byte("changed"))
	if err := app.deliver(ctx, b, "late", bad); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	waitFor(t, b, "late", b.position(0, 1), false)
	deliver(b, "late", firstB)
	checkAck(t, b, "late", firstB.GetGrantId(), connect.CodeAborted)
	waitFor(t, b, "late", b.position(0, 1), true)
	waitFor(t, b, "late", b.position(0, 2), false)
	for _, g := range []*gateway{a, b} {
		deliver(g, "late", takeBatch(t, g, "late", 1))
		waitFor(t, g, "late", g.position(0, 2), true)
	}

	saved := a.db
	a.db = offlineCell{}
	if _, err := a.Pull(ctx, v.PullRequest_builder{Subscriber: "offline"}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	oldB = blocked(b, "offline")
	deliver(b, "offline", replaceExpired(t, b, cb, oldB))
	for range 2 {
		if err := app.deliver(ctx, b, "offline", takeBatch(t, b, "offline", 1)); !errors.Is(err, errPredecessor) {
			t.Fatal(err)
		}
		waitFor(t, b, "offline", b.position(0, 2), false)
		state("offline", 1)
		*cb = cb.Add(lease + skew)
	}
	a.db = saved
	deliver(a, "offline", takeBatch(t, a, "offline", 2))
	deliver(b, "offline", takeBatch(t, b, "offline", 1))
	for _, name := range []string{"view", "late", "offline"} {
		if !reflect.DeepEqual(state(name, 4), want) {
			t.Fatal(name)
		}
		for _, g := range []*gateway{a, b} {
			waitFor(t, g, name, g.position(0, 2), true)
		}
	}
}

func TestOwnerDecisionRetry(t *testing.T) {
	now := time.Unix(100, 0)
	g, _ := cycleCell(t, "A", "a", &now)
	g.singleOnExpiry = true
	out, err := g.CommitDecision(t.Context(), decision("a", "many", 0, pageSize+1))
	if err != nil || out.GetVersion() != pageSize+1 {
		t.Fatal(out, err)
	}
	app := &projectionFile{path: t.TempDir() + "/projection"}
	old := takeBatch(t, g, "view", pageSize)
	if err := app.apply(g, "view", old); err != nil {
		t.Fatal(err)
	}
	app = &projectionFile{path: app.path}
	first := replaceExpired(t, g, &now, old)
	if err := app.deliver(t.Context(), g, "view", first); err != nil {
		t.Fatal(err)
	}
	waitFor(t, g, "view", g.position(0, pageSize), false)
	waitFor(t, g, "view", out.GetToken(), false)
	if err := app.deliver(t.Context(), g, "view", takeBatch(t, g, "view", pageSize)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, g, "view", out.GetToken(), true)
	all, err := app.read()
	if err != nil || len(all["view"].Receipts) != pageSize+1 || len(all["view"].Effects["a"]) != pageSize+1 {
		t.Fatal(all, err)
	}
}
