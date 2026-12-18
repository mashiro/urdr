package cluster

import (
	"os"
	"strings"
	"testing"
)

func fixture(t *testing.T) Status {
	t.Helper()
	b, err := os.ReadFile("testdata/status.json")
	if err != nil {
		t.Fatal(err)
	}
	// fdbcli prints a line before the document.
	s, err := Parse("Using cluster file\n" + string(b))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func expect() Expect {
	e := Expect{Cluster: "trial:stageB@10.0.0.1:4500,10.0.0.2:4500,10.0.0.3:4500", Redundancy: "double", Engine: "ssd", Logs: 3, CommitProxies: 3, GRVProxies: 1, Resolvers: 1, Classes: map[string]string{}}
	for _, host := range []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"} {
		e.Classes[host+":4500"] = "transaction"
		e.Classes[host+":4501"] = "storage"
		e.Classes[host+":8700"] = "stateless"
	}
	return e
}

func TestCheck(t *testing.T) {
	s := fixture(t)
	if err := s.Check(expect()); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]func(*Expect, *Status){
		"other cluster":      func(e *Expect, _ *Status) { e.Cluster = "trial:other@10.0.0.1:4500" },
		"redundancy":         func(e *Expect, _ *Status) { e.Redundancy = "triple" },
		"missing process":    func(e *Expect, _ *Status) { e.Classes["10.0.0.4:4501"] = "storage" },
		"unexpected process": func(e *Expect, _ *Status) { delete(e.Classes, "10.0.0.3:8700") },
		"wrong class":        func(e *Expect, _ *Status) { e.Classes["10.0.0.3:8700"] = "storage" },
		"fewer logs":         func(e *Expect, _ *Status) { e.Logs = 8 },
		"fewer proxies":      func(e *Expect, _ *Status) { e.CommitProxies = 5 },
		"fewer GRV proxies":  func(e *Expect, _ *Status) { e.GRVProxies = 2 },
		"fewer resolvers":    func(e *Expect, _ *Status) { e.Resolvers = 2 },
		"unavailable":        func(_ *Expect, s *Status) { s.Available = false },
		"unreplicated":       func(_ *Expect, s *Status) { s.Replicated = false },
		"unhealthy":          func(_ *Expect, s *Status) { s.Data.State.Healthy = false },
		"log on storage": func(_ *Expect, s *Status) {
			p := s.Processes["00000000000000000000000000000002"]
			p.Roles = append(p.Roles, Role{Role: "log"})
			s.Processes["00000000000000000000000000000002"] = p
		},
	} {
		s, e := fixture(t), expect()
		bad(&e, &s)
		if s.Check(e) == nil {
			t.Fatal(name)
		}
	}
}

func TestLoad(t *testing.T) {
	l := fixture(t).Load()
	if l.Partitions != 52 || l.Moving != 46000000 || len(l.Storage) != 3 || l.Storage[0].Address != "10.0.0.1:4501" {
		t.Fatal(l)
	}
	for _, s := range l.Storage {
		if s.Mutations < 10000 || s.Queries < 10000 || s.Busy <= 0 || s.Stored <= 0 {
			t.Fatal(s)
		}
	}
	if share := l.Share(); share < .25 || share > 1 {
		t.Fatal(share)
	}
	l.Storage[1].Mutations = 0
	if l.Share() != 0 {
		t.Fatal(l.Share())
	}
	if (Load{}).Share() != 0 {
		t.Fatal("no storage serves nothing")
	}
}

func sample(partitions int, mutations ...float64) Load {
	l := Load{Partitions: partitions}
	for _, m := range mutations {
		l.Storage = append(l.Storage, Storage{Mutations: m})
	}
	return l
}

func TestGate(t *testing.T) {
	var g Gate
	steps := []struct {
		load    Load
		settled bool
	}{
		{sample(10, 100, 0), false},  // one storage idle
		{sample(10, 100, 10), false}, // below a quarter of the mean
		{sample(12, 100, 80), false}, // first even sample
		{sample(16, 100, 80), false}, // still splitting
		{sample(16, 100, 90), false}, // stable once
		{sample(16, 90, 100), true},  // stable twice more than the first
		{sample(16, 100, 5), false},  // a setback starts over
		{sample(16, 100, 100), false},
		{sample(16, 100, 100), false},
		{sample(17, 100, 100), true}, // within the allowed drift
	}
	for i, step := range steps {
		if got := g.Observe(step.load); got != step.settled {
			t.Fatal(i, got, g)
		}
	}
	if !strings.Contains(g.String(), "17 partitions") {
		t.Fatal(g.String())
	}
}
