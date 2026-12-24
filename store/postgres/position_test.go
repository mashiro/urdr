package postgres

import (
	"math"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

func positionCell(history logposition.History) *cell {
	return &cell{binding: &binding{Log: logposition.New("s", 4, history), source: "s"}, db: &database{shards: 4}}
}

func TestPositionsOrderLikeSequences(t *testing.T) {
	c := positionCell(logposition.Started("one"))
	last := ""
	for _, seq := range []uint64{1, 2, 255, 256, 65535, 65536, 1 << 40, math.MaxInt64} {
		position := c.position(3, "one", seq)
		if key, err := c.eventKey(position); err != nil || key != (eventKey{shard: 3, seq: seq}) {
			t.Errorf("sequence %d came back as %+v, %v", seq, key, err)
		}
		if at := c.at(3, seq); at != position {
			t.Errorf("sequence %d is at %s, want %s", seq, at, position)
		}
		at, err := store.ParsePosition(position)
		if err != nil || at.Key <= last {
			t.Errorf("sequence %d has the key %q, %v, which is not after %q", seq, at.Key, err, last)
		}
		last = at.Key
	}
}

func TestEventKeyRefusesPositionsItNeverIssued(t *testing.T) {
	c := positionCell(logposition.Started("one"))
	one := "\x00\x00\x00\x00\x00\x00\x00\x01"
	good := store.Position{Source: "s", Epoch: "one", Shard: 3, Key: one}
	if got := c.position(3, "one", 1); got != good.String() {
		t.Fatalf("position = %s, want %s", got, good)
	}
	for name, bad := range map[string]string{
		"another source":           store.Position{Source: "other", Epoch: "one", Shard: 3, Key: one}.String(),
		"another epoch":            store.Position{Source: "s", Epoch: "two", Shard: 3, Key: one}.String(),
		"a shard it does not have": store.Position{Source: "s", Epoch: "one", Shard: 4, Key: one}.String(),
		"a shard past the tables'": store.Position{Source: "s", Epoch: "one", Shard: 1<<16 + 3, Key: one}.String(),
		"a short key":              store.Position{Source: "s", Epoch: "one", Shard: 3, Key: one[1:]}.String(),
		"a long key":               store.Position{Source: "s", Epoch: "one", Shard: 3, Key: one + "\x00"}.String(),
		"no key":                   store.Position{Source: "s", Epoch: "one", Shard: 3}.String(),
		"no sequence":              store.Position{Source: "s", Epoch: "one", Shard: 3, Key: strings.Repeat("\x00", 8)}.String(),
		"a sequence past the last": store.Position{Source: "s", Epoch: "one", Shard: 3, Key: "\x80" + one[1:]}.String(),
		"nothing":                  "",
		"other text":               "bad",
		"more text":                good.String() + "A",
	} {
		if key, err := c.eventKey(bad); connect.CodeOf(err) != connect.CodeInvalidArgument || cellatomic.IsRestored(err) {
			t.Errorf("%s: %+v, %v, want InvalidArgument", name, key, err)
		}
	}
}

// The database keeps the ends of its epochs as sequences. A key has bytes that
// are not UTF-8, which text would not keep.
func TestStoredEpochsKeepTheEnds(t *testing.T) {
	ends := func(seqs ...uint64) (out []string) {
		for _, seq := range seqs {
			out = append(out, logKey(seq))
		}
		return out
	}
	past := logposition.History{
		{ID: "one", Ends: ends(0, 1, 128, 255)},
		{ID: "two", Ends: ends(0, 1, 65535, math.MaxInt64)},
	}
	stored, err := writeEpochs(past)
	if err != nil {
		t.Fatal(err)
	}
	got, err := readEpochs(stored)
	same := func(a, b logposition.Epoch) bool { return a.ID == b.ID && slices.Equal(a.Ends, b.Ends) }
	if err != nil || !slices.EqualFunc(got, past, same) {
		t.Fatalf("read %+v, %v from %s, want %+v", got, err, stored, past)
	}
	c := positionCell(append(got, logposition.Epoch{ID: "three"}))
	for seq, epoch := range map[uint64]string{128: "one", 129: "two", 65535: "two", 65536: "three"} {
		if at, err := store.ParsePosition(c.at(2, seq)); err != nil || at.Epoch != epoch {
			t.Errorf("sequence %d is of epoch %q, %v, want %q", seq, at.Epoch, err, epoch)
		}
	}
	for _, bad := range []string{"", "x", `[{"id":"one","ends":[-1]}]`, `[{"id":"one","ends":["AA"]}]`, `[{"id":"one","ends":[9223372036854775808]}]`} {
		if got, err := readEpochs(bad); err == nil {
			t.Errorf("read %+v from %q", got, bad)
		}
	}
	if stored, err := writeEpochs(logposition.History{{ID: "one", Ends: []string{"short"}}}); err == nil {
		t.Errorf("wrote %s", stored)
	}
}
