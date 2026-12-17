package main

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

func TestStreamKeys(t *testing.T) {
	if denseLayout == 1 {
		g := &gateway{domain: "shop", source: "shop-1"}
		if !bytes.Equal(g.key("head", "a"), tuple.Tuple{"dense", "shop", "shop-1", "head", "a"}.Pack()) {
			t.Fatal("default layout changed")
		}
		return
	}
	g := &gateway{domain: "shop", source: "shop-1"}
	id := "cart\x00one"
	prefix := tuple.Tuple{"dense", g.domain, g.source, "stream", id}.Pack()
	for _, k := range [][]byte{g.key("head", id), g.key("history", id, 1), g.key("outcome", id, "once")} {
		if !bytes.HasPrefix(k, prefix) {
			t.Fatalf("key outside stream prefix: %x", k)
		}
	}
	if bytes.HasPrefix(g.key("head", id+"2"), prefix) {
		t.Fatal("overlapping streams")
	}
	if !bytes.Equal(g.key("log", 1, 2), tuple.Tuple{"dense", g.domain, g.source, "log", 1, 2}.Pack()) {
		t.Fatal("changed log order")
	}
	g.generation = 1
	if !bytes.Equal(g.key("history", id, 1), tuple.Tuple{"dense", g.domain, g.source, "history", id, 1}.Pack()) {
		t.Fatal("changed guarded layout")
	}
}

func TestAuditKey(t *testing.T) {
	g := &gateway{domain: "shop", source: "shop-1"}
	if denseLayout == 1 {
		if _, err := auditKey(g.key("history", "a", 1)); err != nil {
			t.Fatal(err)
		}
		if _, err := auditKey(tuple.Tuple{"dense", "shop", "shop-1", "stream", "a", "history", 1}.Pack()); err == nil {
			t.Fatal("unexpected stream key")
		}
		return
	}
	for _, raw := range []tuple.Tuple{
		{"stream", "a", "history", 1},
		{"stream", "a", "head"},
		{"stream", "a", "outcome", "k"},
		{"log", 1, 2},
		{"counter", 1},
		{"lane", "sub", 1},
	} {
		b := append(tuple.Tuple{"dense", "shop", "shop-1"}, raw...).Pack()
		k, err := auditKey(b)
		if err != nil || !bytes.Equal(g.key(k[0].(string), k[1:]...), b) {
			t.Fatal(raw, k, err)
		}
	}
	for _, raw := range []tuple.Tuple{
		{"head", "a"},
		{"history", "a", 1},
		{"outcome", "a", "k"},
		{"stream", "a"},
		{"stream", "a", "log", 1},
		{"stream", "a", "head", 2},
		{"stream", 5, "head"},
		{"log", 1},
		{"counter", 1, 2},
	} {
		if _, err := auditKey(append(tuple.Tuple{"dense", "shop", "shop-1"}, raw...).Pack()); err == nil {
			t.Fatal("accepted", raw)
		}
	}
}

// auditKey independently decodes the selected layout after a domain-scoped range scan.
func auditKey(raw []byte) (tuple.Tuple, error) {
	key, err := tuple.Unpack(raw)
	if err != nil || len(key) < 5 {
		return nil, fmt.Errorf("bad dense key %x", raw)
	}
	k := key[3:]
	switch k[0] {
	case "counter":
		if len(k) == 2 {
			return k, nil
		}
	case "lane", "log":
		if len(k) == 3 {
			return k, nil
		}
	case "head", "history", "outcome":
		if denseLayout == 1 {
			return k, nil
		}
	case "stream":
		if denseLayout != 3 {
			break
		}
		id, ok := k[1].(string)
		if ok && valid(id) && len(k) >= 3 {
			switch k[2] {
			case "head":
				if len(k) == 3 {
					return tuple.Tuple{"head", id}, nil
				}
			case "history", "outcome":
				if len(k) == 4 {
					return tuple.Tuple{k[2], id, k[3]}, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("unexpected dense key %x", raw)
}
