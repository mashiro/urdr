package main

import (
	"maps"
	"math"
	"slices"
	"testing"
)

func TestPositions(t *testing.T) {
	if _, err := ordinal(65536); err == nil {
		t.Fatal("overflow")
	}
	if n, err := ordinal(65535); err != nil || n != 65535 {
		t.Fatal(n, err)
	}
	s := space{"source", true}
	c := command{1, []uint32{1, 2, 1}}
	db := map[string]string{}
	get := func(k string) (string, error) { return db[k], nil }
	p, e := s.plan(c, get, nil)
	if e != nil {
		t.Fatal(e)
	}
	if len(db) != 0 {
		t.Fatal("aborted plan leaked writes")
	}
	stamp := "0123456789"
	out := p.apply(db, stamp)
	if len(out) != 3 || out[0].lane == out[1].lane || out[0].lane != out[2].lane || out[2].pos != stamp+"\x00\x02" || out[2].version != 2 {
		t.Fatal(out)
	}
	for _, r := range out {
		if db[r.key()] == "" {
			t.Fatal("missing log")
		}
	}
	if len(db) != 9 {
		t.Fatal(len(db))
	}
	before := maps.Clone(db)
	if _, e = s.plan(command{2, c.streams}, get, map[uint32]uint64{1: 2, 2: 0}); e == nil || !maps.Equal(db, before) {
		t.Fatal("stale second head")
	}
	next, err := s.plan(command{2, c.streams}, get, nil)
	if err != nil {
		t.Fatal(err)
	}
	later := next.apply(db, "9123456789")
	before = maps.Clone(db)
	replay, e := s.plan(c, get, map[uint32]uint64{1: 0})
	if e != nil || !replay.replay || replay.outcome != p.saved(stamp) || !slices.Equal(replay.rows, out) || len(replay.writes) != 0 || !maps.Equal(before, db) {
		t.Fatal("lost reply", e)
	}
	if _, e = s.plan(command{1, []uint32{1}}, get, nil); e == nil {
		t.Fatal("changed request")
	}
	start, e := out[0].lane.after(out[0])
	if e != nil || start <= out[0].key() || start > out[2].key() || out[2].key() >= later[0].key() {
		t.Fatal("sparse seek")
	}
	wrong := out[0].lane
	wrong.source = "other"
	if _, e = wrong.after(out[0]); e == nil {
		t.Fatal("foreign cursor")
	}
	if _, e = out[1].lane.after(out[0]); e == nil {
		t.Fatal("foreign shard")
	}
}

func TestDense(t *testing.T) {
	s := space{"dense", false}
	db := map[string]string{}
	get := func(k string) (string, error) { return db[k], nil }
	c := command{1, []uint32{1, 1}}
	p, e := s.plan(c, get, nil)
	if e != nil {
		t.Fatal(e)
	}
	rows := p.apply(db, "")
	if rows[0].pos != number(1) || rows[1].pos != number(2) {
		t.Fatal(rows)
	}
	db[rows[0].lane.counter()] = number(math.MaxUint64 - 1)
	if _, e = s.plan(command{2, c.streams}, get, nil); e == nil {
		t.Fatal("counter overflow")
	}
}

func (b batch) apply(db map[string]string, stamp string) []record {
	for _, m := range b.writes {
		k, v := m.resolve(stamp)
		db[k] = v
	}
	return b.resolved(stamp)
}

func TestAudit(t *testing.T) {
	for _, sparse := range []bool{true, false} {
		s := space{"trial/", sparse}
		db := map[string]string{}
		get := func(k string) (string, error) { return db[k], nil }
		var results []result
		for i := 1; i <= 2; i++ {
			c := command{uint64(i), []uint32{1, 1}}
			p, e := s.plan(c, get, nil)
			if e != nil {
				t.Fatal(e)
			}
			stamp := number(uint64(i)) + "ab"
			rows := p.apply(db, stamp)
			results = append(results, result{c, rows})
		}
		if err := s.audit(results, db); err != nil {
			t.Fatal(err)
		}
		if err := s.audit(append(results, results[0]), db); err == nil {
			t.Fatal("duplicate")
		}
		for k, v := range db {
			delete(db, k)
			if err := s.audit(results, db); err == nil {
				t.Fatalf("missing %x", k)
			}
			db[k] = v
		}
		db["orphan"] = "1"
		if err := s.audit(results, db); err == nil {
			t.Fatal("orphan")
		}
	}
}

func TestSchedule(t *testing.T) {
	for _, name := range []string{"uniform", "shard", "hot", "batch"} {
		cs := schedule(name, 256)
		seen := map[uint32]bool{}
		shards := map[byte]int{}
		for i, c := range cs {
			if c.id != uint64(i+1) {
				t.Fatal("unstable id")
			}
			id := c.streams[0]
			seen[id] = true
			shards[route(id)]++
			if (name == "batch") != (len(c.streams) == 4) {
				t.Fatal("batch size")
			}
		}
		switch name {
		case "uniform", "batch":
			if len(shards) != 64 || len(seen) != 256 {
				t.Fatal(name)
			}
		case "shard":
			if len(shards) != 1 || len(seen) != 256 {
				t.Fatal(name)
			}
		case "hot":
			if len(seen) != 1 {
				t.Fatal(name)
			}
		}
	}
}

// Model FDB validation against a winner committed since the losing read.
func TestConflict(t *testing.T) {
	for _, sparse := range []bool{true, false} {
		s := space{"test/", sparse}
		for _, sharedHead := range []bool{true, false} {
			db := map[string]string{}
			reads := map[string]string{}
			get := func(k string) (string, error) { reads[k] = db[k]; return db[k], nil }
			cs := schedule("shard", 2)
			if sharedHead {
				cs[1].streams[0] = cs[0].streams[0]
			}
			loser, err := s.plan(cs[1], get, nil)
			if err != nil {
				t.Fatal(err)
			}
			winner, err := s.plan(cs[0], func(k string) (string, error) { return db[k], nil }, nil)
			if err != nil {
				t.Fatal(err)
			}
			first := winner.apply(db, "1234567890")
			results := []result{{cs[0], first}}
			conflict := false
			for k, v := range reads {
				if db[k] != v {
					conflict = true
				}
			}
			if conflict != (!sparse || sharedHead) {
				t.Fatal("unexpected conflict", reads)
			}
			if !conflict {
				results = append(results, result{cs[1], loser.apply(db, "2345678901")})
			}
			if err = s.audit(results, db); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestCommandLimit(t *testing.T) {
	for n, want := range map[int]bool{0: false, 64: true, 8192: true, 24575: false, 24576: true, 24640: false} {
		if validCommands(n) != want {
			t.Errorf("validCommands(%d) should be %t", n, want)
		}
	}
}
