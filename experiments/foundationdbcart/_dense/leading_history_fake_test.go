//go:build ownerfake

package main

import (
	"errors"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

func damagePrevious(t *testing.T, g *gateway, id string, version uint64, fault string) {
	t.Helper()
	db := g.db.(*ownerDB)
	key := string(g.key("history", id, version))
	prev := new(v.ClusterRecord)
	if err := proto.Unmarshal(db.data[key], prev); err != nil || prev.GetVersion() != version {
		t.Fatal(prev, err)
	}
	switch fault {
	case "missing":
		delete(db.data, key)
		return
	case "malformed":
		db.data[key] = []byte{0xff}
		return
	case "unknown", "local":
		_, pos, err := store.PositionSource(prev.GetPosition())
		if err != nil {
			t.Fatal(err)
		}
		source := "unknown"
		if fault == "local" {
			source = g.source
		}
		prev.SetPosition(store.ScopePosition(source, pos))
	case "payload":
		prev.GetEvent().SetData([]byte("changed"))
	default:
		t.Fatal(fault)
	}
	raw, err := proto.Marshal(prev)
	if err != nil {
		t.Fatal(err)
	}
	db.data[key] = raw
}

func checkEffects(t *testing.T, app *projectionFile, id string, want []string) {
	t.Helper()
	state, err := app.read()
	if err != nil || len(state["view"].Receipts) != len(want) || !slices.Equal(state["view"].Effects[id], want) {
		t.Fatal(state, err)
	}
}

func TestOwnerLeadingHistory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		prior int
		fault string
	}{
		{"decision split", pageSize, "missing"},
		{"tail append", 1, "malformed"},
		{"changed payload", 1, "payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Unix(100, 0)
			g, _ := cycleCell(t, "A", "a", &now)
			g.moveBoundary = true
			appendEvents := func(key string, version uint64, n int) {
				t.Helper()
				if _, err := g.CommitDecision(ctx, decision("a", key, version, n)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.prior == pageSize {
				appendEvents("first", 0, pageSize+1)
			} else {
				appendEvents("first", 0, 1)
			}
			// Drain the short tail before appending the successor.
			app := &projectionFile{path: t.TempDir() + "/projection"}
			if err := app.deliver(ctx, g, "view", takeBatch(t, g, "view", tc.prior)); err != nil {
				t.Fatal(err)
			}
			prior := uint64(tc.prior)
			damagePrevious(t, g, "a", prior, tc.fault)
			if prior == 1 {
				appendEvents("next", prior, 1)
			}
			// A second subscriber still needs the damaged value as a candidate.
			if _, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: "other"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatal(err)
			}
			if _, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: "view", Token: g.position(0, prior)}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatal(err)
			}
			token := g.position(0, prior+1)
			waitFor(t, g, "view", token, false)
			if err := app.deliver(ctx, g, "view", takeBatch(t, g, "view", 1)); err != nil {
				t.Fatal(err)
			}
			waitFor(t, g, "view", token, true)
			waitFor(t, g, "other", token, false)
			var want []string
			for q := uint64(1); q <= prior+1; q++ {
				want = append(want, g.position(0, q))
			}
			checkEffects(t, app, "a", want)
		})
	}
}

func TestOwnerLeadingInteriorControl(t *testing.T) {
	for _, fault := range []string{"missing", "malformed", "unknown", "payload"} {
		t.Run(fault, func(t *testing.T) {
			a, _, _, _ := oppositeMoves(t)
			a.moveBoundary = true
			damagePrevious(t, a, "z", 1, fault)
			if fault == "missing" || fault == "malformed" {
				_, err := a.Pull(t.Context(), v.PullRequest_builder{Subscriber: "view"}.Build())
				if connect.CodeOf(err) != connect.CodeDataLoss {
					t.Fatal(err)
				}
				waitFor(t, a, "view", a.position(0, 1), false)
				return
			}
			// The envelope still looks foreign. Its contents are not authenticated.
			takeBatch(t, a, "view", 1)
		})
	}
}

func TestOwnerLeadingDamageAfterCut(t *testing.T) {
	a, b, _, _ := oppositeMoves(t)
	a.moveBoundary, b.moveBoundary = true, true
	app := &projectionFile{path: t.TempDir() + "/projection"}
	for _, g := range []*gateway{a, b} {
		if err := app.deliver(t.Context(), g, "view", takeBatch(t, g, "view", 1)); err != nil {
			t.Fatal(err)
		}
	}
	// The old layout saw z's foreign predecessor before the first Ack.
	damagePrevious(t, a, "z", 1, "missing")
	if err := app.deliver(t.Context(), a, "view", takeBatch(t, a, "view", 1)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, a, "view", a.position(0, 2), true)
}

func TestOwnerLeadingForgedInteriorCycle(t *testing.T) {
	a, b, ca, cb := oppositeMoves(t)
	a.moveBoundary, b.moveBoundary = true, true
	damagePrevious(t, a, "z", 1, "local")
	damagePrevious(t, b, "a", 1, "local")
	app := &projectionFile{path: t.TempDir() + "/projection"}
	for range 2 {
		for _, g := range []*gateway{a, b} {
			p := takeBatch(t, g, "view", 2)
			if err := app.deliver(t.Context(), g, "view", p); !errors.Is(err, errPredecessor) {
				t.Fatal(err)
			}
			waitFor(t, g, "view", g.position(0, 1), false)
		}
		*ca = ca.Add(lease + skew)
		*cb = cb.Add(lease + skew)
	}
	checkEffects(t, app, "a", nil)
}

func TestOwnerLeadingImport(t *testing.T) {
	for _, fault := range []string{"missing", "malformed", "unknown", "local", "payload"} {
		t.Run(fault, func(t *testing.T) {
			ctx := t.Context()
			m, old, _, clock, app := movedBatch(t)
			g := m.dst
			g.moveBoundary = true
			damagePrevious(t, g, "a", 3, fault)
			if _, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamId: "a"}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
				t.Fatal(err)
			}
			first := takeBatch(t, g, "view", 1)
			if err := app.deliver(ctx, g, "view", first); !errors.Is(err, errPredecessor) {
				t.Fatal(err)
			}
			checkEffects(t, app, "a", nil)
			token := g.position(0, 1)
			waitFor(t, g, "view", token, false)
			if err := app.deliver(ctx, m.src, "view", old); err != nil {
				t.Fatal(err)
			}
			waitFor(t, m.src, "view", m.src.position(0, 6), true)
			*clock = retryTicket(t, first).Expires.Add(skew)
			issued := takeBatch(t, g, "view", 1)
			if err := app.apply(g, "view", issued); err != nil {
				t.Fatal(err)
			}
			// Lose Ack, reopen the projection and grow the tail before takeover.
			app = &projectionFile{path: app.path}
			out, err := g.CommitDecision(ctx, decision("a", "tail", 4, 1))
			if err != nil {
				t.Fatal(err)
			}
			*clock = retryTicket(t, issued).Expires.Add(skew)
			retry := takeBatch(t, g, "view", 1)
			if !proto.Equal(first.GetRecords()[0], retry.GetRecords()[0]) {
				t.Fatal(retry)
			}
			checkAck(t, g, "view", issued.GetGrantId(), connect.CodeAborted)
			waitFor(t, g, "view", token, false)
			if err := app.deliver(ctx, g, "view", retry); err != nil {
				t.Fatal(err)
			}
			waitFor(t, g, "view", token, true)
			waitFor(t, g, "view", out.GetToken(), false)
			var want []string
			for _, r := range old.GetRecords() {
				if r.GetStreamId() == "a" {
					want = append(want, r.GetPosition())
				}
			}
			state, err := app.read()
			if err != nil || len(state["view"].Receipts) != 7 || !slices.Equal(state["view"].Effects["a"], append(want, token)) {
				t.Fatal(state, err)
			}
		})
	}
}
