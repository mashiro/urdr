//go:build ownerfake

package main

import (
	"bytes"
	"fmt"
	"maps"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func copyFixture(t *testing.T) (move, *ownerDB, *ownerDB, map[string][]byte) {
	t.Helper()
	a, src := fixture()
	b, dst := fixture()
	b.source = "B"
	b.generation++
	r := a.route("a")
	other := "z"
	if a.route(other) == r {
		t.Fatal("expected separate buckets")
	}
	for _, route := range []ownerRoute{r, a.route(other)} {
		if err := a.register(route); err != nil {
			t.Fatal(err)
		}
	}
	want := map[string][]byte{}
	for i, id := range []string{other, "a", peer(a, r, "empty"), peer(a, r, "reject")} {
		req := decision(id, "cmd", 0, 0)
		if i < 2 {
			req = decision(id, "cmd", 0, 3)
		}
		if i == 3 {
			req.SetRejection([]byte("no"))
		}
		if _, err := a.CommitDecision(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			continue
		}
		keep := func(k fdb.Key) { want[string(k)] = bytes.Clone(src.data[string(k)]) }
		keep(a.key("outcome", id, "cmd"))
		if i == 1 {
			keep(a.key("head", id))
			for n := 1; n <= 3; n++ {
				keep(a.key("history", id, n))
			}
		}
	}
	return move{a, b, r, "move-1"}, src, dst, want
}

func peer(a *gateway, r ownerRoute, prefix string) string {
	for i := 0; ; i++ {
		id := fmt.Sprint(prefix, i)
		if a.route(id) == r {
			return id
		}
	}
}

func advanceTo(t *testing.T, m move, phase string, limit int) {
	t.Helper()
	for range 100 {
		got, err := m.step(limit)
		if err != nil {
			t.Fatal(err)
		}
		if got == phase {
			return
		}
	}
	t.Fatal("no progress", phase)
}

func TestOwnerCopy(t *testing.T) {
	for _, size := range []int{1, 2, 3, 32} {
		for _, loss := range []string{"", "absent", "committed"} {
			t.Run(fmt.Sprint(size, "/", loss), func(t *testing.T) {
				m, src, dst, want := copyFixture(t)
				src.unknown = loss
				if err := m.begin(); err != nil {
					t.Fatal(err)
				}
				for range 100 {
					src.unknown, dst.unknown = loss, loss
					phase, err := m.step(size)
					if err != nil {
						t.Fatal(err)
					}
					// Discard all mover state and restart with only persisted keys.
					for _, tx := range dst.attempts {
						if len(tx.Writes) > size+1 {
							t.Fatal("oversized page")
						}
					}
					src = &ownerDB{data: maps.Clone(src.data)}
					dst = &ownerDB{data: maps.Clone(dst.data)}
					m.src.db, m.dst.db = src, dst
					m = move{m.src, m.dst, m.src.route("a"), "move-1"}
					if phase == "verified" {
						break
					}
				}
				advanceTo(t, m, "verified", size)
				if len(dst.data) != len(want)+2 {
					t.Fatal("unexpected destination keys", len(dst.data))
				}
				for k, v := range want {
					if len(v) == 0 || !bytes.Equal(dst.data[string(m.prefix())+k], v) {
						t.Fatalf("lost or changed %x", k)
					}
				}
				staged := func(k fdb.Key) []byte { return dst.data[string(m.prefix())+string(k)] }
				out, err := saved(staged(m.src.key("outcome", "a", "cmd")), "add", []byte("cmd"))
				if err != nil || out.GetToken() != m.src.position(0, 6) {
					t.Fatal(out, err)
				}
				for n := 1; n <= 3; n++ {
					rec := new(v.ClusterRecord)
					if err := proto.Unmarshal(staged(m.src.key("history", "a", n)), rec); err != nil || rec.GetPosition() != m.src.position(0, uint64(n+3)) {
						t.Fatal(rec, err)
					}
				}
				for _, g := range []*gateway{m.src, m.dst} {
					if _, err := g.CommitDecision(t.Context(), decision("a", "new", 0, 1)); err == nil {
						t.Fatal("writable")
					}
				}
			})
		}
	}
}

func refuse(t *testing.T, m move) {
	t.Helper()
	if got, err := m.step(2); err == nil {
		t.Fatal("accepted stale move", got)
	}
}

func TestOwnerCopyAuthority(t *testing.T) {
	m, src, dst, _ := copyFixture(t)
	refuse(t, move{m.src, m.dst, m.route, ""})
	for _, n := range []int{0, 33} {
		if _, err := m.step(n); err == nil {
			t.Fatal(n)
		}
	}
	rival, other := fixture()
	rival.source = "C"
	rival.generation++
	competing := move{m.src, rival, m.route, m.id}
	src.before = func() {
		if err := m.begin(); err != nil {
			t.Fatal(err)
		}
	}
	if err := competing.begin(); err == nil {
		t.Fatal("competing freeze")
	}
	refuse(t, competing)
	if len(other.data) != 0 {
		t.Fatal("retargeted")
	}
	stale := m
	stale.id = "later"
	refuse(t, stale)
	stale = m
	stale.route.generation--
	refuse(t, stale)
	stale = m
	stale.route.source = "A2"
	refuse(t, stale)
	stale = m
	stale.route = m.src.route("z")
	refuse(t, stale)
	advanceTo(t, m, "copy", 1)
	lookup := v.LookupDecisionRequest_builder{StreamId: "a", CommandId: "cmd", Command: "add", Payload: []byte("cmd")}.Build()
	if out, err := m.dst.LookupDecision(t.Context(), lookup); err == nil || out != nil {
		t.Fatal("visible staging", out)
	}
	if err := m.dst.register(m.dst.route("a")); err == nil {
		t.Fatal("registered staging bucket")
	}
	if err := m.src.register(m.route); err == nil {
		t.Fatal("registered retired bucket")
	}
	for _, g := range []*gateway{m.src, m.dst} {
		if _, err := g.CommitDecision(t.Context(), decision("a", "new", 0, 1)); err == nil {
			t.Fatal("unverified write")
		}
	}
	// A second source can seal locally but cannot displace the reservation.
	c, third := fixture()
	c.source = "D"
	if err := c.register(c.route("a")); err != nil {
		t.Fatal(err)
	}
	second := move{c, m.dst, c.route("a"), m.id}
	if err := second.begin(); err != nil {
		t.Fatal(err)
	}
	advanceTo(t, second, "manifest", 1)
	before := maps.Clone(dst.data)
	for range 5 {
		if _, err := second.step(1); err != nil {
			break
		}
	}
	refuse(t, second)
	if len(third.data) == 0 || !maps.EqualFunc(before, dst.data, bytes.Equal) {
		t.Fatal("replaced reservation")
	}
	for _, db := range []*ownerDB{src, dst} {
		g := m.src
		if db == dst {
			g = m.dst
		}
		key := string(g.guardKey(m.route))
		old := db.data[key]
		db.data[key] = []byte("changed")
		refuse(t, m)
		db.data[key] = old
	}
	// A concurrent mover completes while an older page is waiting to commit.
	dst.before = func() { advanceTo(t, m, "verified", 2) }
	if phase, err := m.step(1); err != nil || phase != "retry" {
		t.Fatal(phase, err)
	}
	advanceTo(t, m, "verified", 1)
	refuse(t, competing)
}

func TestOwnerCopyMismatch(t *testing.T) {
	for _, fault := range []string{"missing", "duplicate", "corrupt", "foreign", "collision", "source drift"} {
		t.Run(fault, func(t *testing.T) {
			m, src, dst, _ := copyFixture(t)
			if err := m.begin(); err != nil {
				t.Fatal(err)
			}
			advanceTo(t, m, "copy", 1)
			prefix := string(m.prefix())
			head := string(m.src.key("head", "a"))
			if fault == "collision" {
				dst.data[prefix+head] = src.data[head]
				refuse(t, m)
				return
			}
			if fault == "source drift" {
				delete(src.data, head)
			} else {
				advanceTo(t, m, "verify", 1)
				outcome := string(m.src.key("outcome", peer(m.src, m.route, "reject"), "cmd"))
				switch fault {
				case "missing":
					delete(dst.data, prefix+outcome)
				case "duplicate":
					dst.data[prefix+outcome+"x"] = dst.data[prefix+outcome]
				case "corrupt":
					dst.data[prefix+head] = []byte("12345678")
				case "foreign":
					foreign := string(m.src.key("head", "z"))
					delete(dst.data, prefix+head)
					dst.data[prefix+foreign] = src.data[foreign]
				}
			}
			for range 30 {
				phase, err := m.step(1)
				if err != nil {
					return
				}
				if phase == "verified" {
					t.Fatal("verified mismatch")
				}
			}
			t.Fatal("no mismatch reported")
		})
	}
}

func TestOwnerCopyOccupied(t *testing.T) {
	m, _, dst, _ := copyFixture(t)
	if err := m.dst.register(m.dst.route("a")); err != nil {
		t.Fatal(err)
	}
	before := maps.Clone(dst.data)
	if err := m.begin(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		advanceTo(t, m, "manifest", 32)
	}
	if _, err := m.step(32); err == nil {
		t.Fatal("occupied target accepted")
	}
	if !maps.EqualFunc(before, dst.data, bytes.Equal) {
		t.Fatal("changed occupied target")
	}
}
