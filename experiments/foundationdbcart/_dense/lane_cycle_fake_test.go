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

func cycleCell(t *testing.T, source, id string, clock *time.Time) (*gateway, *gateway) {
	t.Helper()
	db := &ownerDB{data: map[string][]byte{}, allowSnapshot: true}
	openAt := func(gen uint64) *gateway {
		g, err := bindLayout(db, "test", "cart", source, 1, gen)
		if err != nil {
			t.Fatal(err)
		}
		g.now = func() time.Time { return *clock }
		return g
	}
	old, next := openAt(7), openAt(8)
	if err := old.register(old.route(id)); err != nil {
		t.Fatal(err)
	}
	return old, next
}

func oppositeMoves(t *testing.T) (*gateway, *gateway, *time.Time, *time.Time) {
	t.Helper()
	ctx := t.Context()
	ca, cb := time.Unix(900000, 0), time.Unix(100, 0)
	a, newA := cycleCell(t, "A", "a", &ca)
	b, newB := cycleCell(t, "B", "z", &cb)
	if a.route("a").bucket == b.route("z").bucket {
		t.Fatal("same bucket")
	}
	write := func(g *gateway, id, key string, version, seq uint64) {
		t.Helper()
		out, err := g.CommitDecision(ctx, decision(id, key, version-1, 1))
		if err != nil || out.GetVersion() != version || out.GetToken() != g.position(0, seq) {
			t.Fatal(id, out, err)
		}
	}
	write(a, "a", "first", 1, 1)
	write(b, "z", "first", 1, 1)
	transfer := func(src, dst *gateway, id string) {
		t.Helper()
		m := move{src, dst, src.route(id), "move-" + id}
		if err := m.begin(); err != nil {
			t.Fatal(err)
		}
		advanceTo(t, m, "verified", 2)
		installTo(t, m, "ready")
		if err := m.activate(); err != nil {
			t.Fatal(err)
		}
		write(m.dst, id, "next", 2, 2)
	}
	transfer(a, newB, "a")
	transfer(b, newA, "z")
	return a, b, &ca, &cb
}

func TestOwnerLaneCycle(t *testing.T) {
	ctx := t.Context()
	a, b, ca, cb := oppositeMoves(t)

	app := &projectionFile{path: t.TempDir() + "/projection"}
	check := func(g *gateway, name string, passed bool) {
		t.Helper()
		for _, seq := range []uint64{1, 2} {
			waitFor(t, g, name, g.position(0, seq), passed)
		}
	}
	blocked := func(g *gateway, first, second string) *v.PullResponse {
		t.Helper()
		p := takeBatch(t, g, "view", 2)
		for i, id := range []string{first, second} {
			r := p.GetRecords()[i]
			if r.GetStreamId() != id || r.GetVersion() != uint64(i+1) || r.GetPosition() != g.position(0, uint64(i+1)) {
				t.Fatal(r)
			}
		}
		if err := app.deliver(ctx, g, "view", p); !errors.Is(err, errPredecessor) {
			t.Fatal(err)
		}
		check(g, "view", false)
		return p
	}
	for range 3 {
		blocked(a, "a", "z")
		blocked(b, "z", "a")
		state, err := app.read()
		if err != nil || len(state) != 0 {
			t.Fatal(state, err)
		}
		*ca, *cb = ca.Add(lease+skew), cb.Add(lease+skew)
	}

	app.persistPrefix = true
	old := blocked(a, "a", "z")
	app = &projectionFile{path: app.path, persistPrefix: true}
	state, err := app.read()
	s := state["view"]
	if err != nil || len(s.Receipts) != 1 || len(s.Effects) != 1 || !slices.Equal(s.Effects["a"], []string{a.position(0, 1)}) {
		t.Fatal(state, err)
	}
	var partial grant
	if err := json.Unmarshal([]byte(old.GetGrantId()), &partial); err != nil {
		t.Fatal(err)
	}
	partial.End--
	checkAck(t, a, "view", string(encode(partial)), connect.CodeAborted)
	check(a, "view", false)
	if err := app.deliver(ctx, b, "view", takeBatch(t, b, "view", 2)); err != nil {
		t.Fatal(err)
	}
	check(b, "view", true)
	check(a, "view", false)
	*ca = ca.Add(lease)
	checkAck(t, a, "view", old.GetGrantId(), connect.CodeAborted)
	takeBatch(t, a, "view", 0)
	*ca = ca.Add(skew)
	retry := takeBatch(t, a, "view", 2)
	bad := proto.CloneOf(retry)
	bad.GetRecords()[0].GetEvent().SetData([]byte("changed"))
	if err := app.deliver(ctx, a, "view", bad); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
	check(a, "view", false)
	if err := app.apply(a, "view", retry); err != nil {
		t.Fatal(err)
	}
	app = &projectionFile{path: app.path, persistPrefix: true}
	check(a, "view", false)
	if err := app.deliver(ctx, a, "view", retry); err != nil {
		t.Fatal(err)
	}
	check(a, "view", true)
	check(a, "other", false)
	check(b, "other", false)
	state, err = app.read()
	s = state["view"]
	if err != nil || len(state) != 1 || len(s.Receipts) != 4 || len(s.Effects) != 2 ||
		!slices.Equal(s.Effects["a"], []string{a.position(0, 1), b.position(0, 2)}) ||
		!slices.Equal(s.Effects["z"], []string{b.position(0, 1), a.position(0, 2)}) {
		t.Fatal(state, err)
	}

	// A fresh subscriber cannot borrow view's receipts during an outage.
	saved := a.db
	a.db = offlineCell{}
	if _, err := a.Pull(ctx, v.PullRequest_builder{Subscriber: "other"}.Build()); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	for range 2 {
		if err := app.deliver(ctx, b, "other", takeBatch(t, b, "other", 2)); !errors.Is(err, errPredecessor) {
			t.Fatal(err)
		}
		check(b, "other", false)
		*cb = cb.Add(lease + skew)
	}
	state, err = app.read()
	other := state["other"]
	if err != nil || len(other.Receipts) != 1 || len(other.Effects) != 1 || !slices.Equal(other.Effects["z"], []string{b.position(0, 1)}) {
		t.Fatal(state, err)
	}
	a.db = saved
	for _, g := range []*gateway{a, b} {
		if err := app.deliver(ctx, g, "other", takeBatch(t, g, "other", 2)); err != nil {
			t.Fatal(err)
		}
		check(g, "other", true)
	}
	state, err = app.read()
	if err != nil || !reflect.DeepEqual(state["other"], s) || !reflect.DeepEqual(state["view"], s) {
		t.Fatal(state, err)
	}
}
