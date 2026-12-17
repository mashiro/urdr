//go:build densesystem

package main

import (
	"encoding/binary"
	"testing"
	"time"
)

func TestHybridStripes(t *testing.T) {
	now := time.Now()
	c := &vectorClient{}
	if c.stripe("a", now) != 0 {
		t.Fatal("default changed")
	}
	c.heads = &headCache{byID: map[string]committedHead{}}
	for i, id := range []string{"a", "b", "c"} {
		raw := binary.BigEndian.AppendUint64(nil, 41+uint64(i/2))
		c.heads.byID[id] = committedHead{raw, now}
	}
	if c.stripe("a", now) != c.stripe("b", now) || c.stripe("c", now) == c.stripe("a", now) {
		t.Fatal("wrong queue")
	}
	if c.stripe("a", now.Add(time.Second)) != 0 || c.stripe("missing", now) != 0 {
		t.Fatal("cold head")
	}
}
