package postgres

import (
	"math"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

func TestPositionsOrderLikeSequences(t *testing.T) {
	c := &cell{source: "s", db: &database{shards: 4}}
	last := ""
	for _, seq := range []uint64{1, 2, 255, 256, 65535, 65536, 1 << 40, math.MaxInt64} {
		position := c.position(3, seq)
		if key, err := c.eventKey(position); err != nil || key != (eventKey{shard: 3, seq: seq}) {
			t.Errorf("sequence %d came back as %+v, %v", seq, key, err)
		}
		at, err := store.ParsePosition(position)
		if err != nil || at.Key <= last {
			t.Errorf("sequence %d has the key %q, %v, which is not after %q", seq, at.Key, err, last)
		}
		last = at.Key
	}
}

func TestEventKeyRefusesPositionsItNeverIssued(t *testing.T) {
	c := &cell{source: "s", db: &database{shards: 4}}
	one := "\x00\x00\x00\x00\x00\x00\x00\x01"
	good := store.Position{Source: "s", Shard: 3, Key: one}
	if got := c.position(3, 1); got != good.String() {
		t.Fatalf("position = %s, want %s", got, good)
	}
	for name, bad := range map[string]string{
		"another source":           store.Position{Source: "other", Shard: 3, Key: one}.String(),
		"a shard it does not have": store.Position{Source: "s", Shard: 4, Key: one}.String(),
		"a shard past the tables'": store.Position{Source: "s", Shard: 1<<16 + 3, Key: one}.String(),
		"a short key":              store.Position{Source: "s", Shard: 3, Key: one[1:]}.String(),
		"a long key":               store.Position{Source: "s", Shard: 3, Key: one + "\x00"}.String(),
		"no sequence":              store.Position{Source: "s", Shard: 3, Key: strings.Repeat("\x00", 8)}.String(),
		"a sequence past the last": store.Position{Source: "s", Shard: 3, Key: "\x80" + one[1:]}.String(),
		"nothing":                  "",
		"other text":               "bad",
		"more text":                good.String() + "A",
	} {
		if key, err := c.eventKey(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %+v, %v, want InvalidArgument", name, key, err)
		}
	}
}
