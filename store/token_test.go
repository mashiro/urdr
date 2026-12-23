package store_test

import (
	"slices"
	"testing"

	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

func TestEventKeyAndToken(t *testing.T) {
	k := store.EventKey{Shard: 17, Seq: 40291}
	if got := k.String(); got != "17:40291" {
		t.Fatalf("String() = %q, want 17:40291", got)
	}
	parsed, err := store.ParseEventKey("17:40291")
	if err != nil || parsed != k {
		t.Fatalf("ParseEventKey = %v, %v; want %v", parsed, err, k)
	}
	if z, err := store.ParseEventKey(""); err != nil || !z.IsZero() {
		t.Fatalf("ParseEventKey(\"\") = %v, %v", z, err)
	}
	if _, err := store.ParseEventKey("17:0"); err == nil {
		t.Fatal("expected error for seq 0")
	}

	tok := store.FormatToken(
		store.EventKey{Shard: 42, Seq: 10},
		store.EventKey{Shard: 17, Seq: 5},
		store.EventKey{Shard: 17, Seq: 9},
		store.EventKey{},
	)
	if tok != "17:5,17:9,42:10" {
		t.Fatalf("FormatToken = %q, want 17:5,17:9,42:10", tok)
	}
	keys, err := store.ParseToken(tok)
	if err != nil || !slices.Equal(keys, []store.EventKey{{Shard: 17, Seq: 5}, {Shard: 17, Seq: 9}, {Shard: 42, Seq: 10}}) {
		t.Fatalf("ParseToken = %v, %v", keys, err)
	}
}

func TestCursorRoundTrip(t *testing.T) {
	c := logcursor.Cursor{0: 1, 5: 42, 63: 999999999}
	enc := c.Encode()
	if enc == "" {
		t.Fatal("empty encoding")
	}
	dec, err := logcursor.Decode(enc)
	if err != nil {
		t.Fatalf("DecodeCursor: %v", err)
	}
	if len(dec) != len(c) {
		t.Fatalf("len(dec) = %d, want %d", len(dec), len(c))
	}
	for sh, seq := range c {
		if dec[sh] != seq {
			t.Fatalf("dec[%d] = %d, want %d", sh, dec[sh], seq)
		}
	}
	empty, err := logcursor.Decode("")
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty decode = %v, %v", empty, err)
	}
}

func TestShardDeterministic(t *testing.T) {
	s1 := store.Shard(store.StreamRef{Type: "cart", ID: "42"}, 64)
	s2 := store.Shard(store.StreamRef{Type: "cart", ID: "42"}, 64)
	if s1 != s2 || s1 < 0 || s1 >= 64 {
		t.Fatalf("Shard = %d, %d", s1, s2)
	}
}
