package main

import (
	"encoding/binary"
	"testing"
)

func TestOwned(t *testing.T) {
	s := space{"trial/", true}
	var p ownership
	a, b := schedule("shard", 2)[0], schedule("shard", 2)[1]
	if p.gate(a) != p.gate(b) || p.gate(a) == p.gate(schedule("uniform", 2)[1]) {
		t.Fatal("incorrect shard serialization")
	}
	c := schedule("batch", 1)[0]
	l := lane{s.source, 0}
	db := map[string]string{}
	planned, err := s.plan(c, func(k string) (string, error) { return db[k], nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := planned.apply(db, "0123456789")
	results := []result{{c, rows}}
	if err := s.auditOwned(results, db); err == nil {
		t.Fatal("missing total")
	}
	db[l.counter()] = string(binary.LittleEndian.AppendUint64(nil, 3))
	if err := s.auditOwned(results, db); err == nil {
		t.Fatal("wrong sibling total")
	}
	db[l.counter()] = string(binary.LittleEndian.AppendUint64(nil, 4))
	if err := s.auditOwned(results, db); err != nil {
		t.Fatal(err)
	}
}
