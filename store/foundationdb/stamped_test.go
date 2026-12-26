package foundationdb

import (
	"bytes"
	"encoding/binary"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// A directory block lists its newest decision first. Any range of versions
// must get the stamps that the decisions' transactions gave them.
func TestBlockPositions(t *testing.T) {
	g := &gateway{source: "s", shards: 4, blockEntries: 8, log: logposition.New("s", 4, logposition.Started("one"))}
	var block []byte
	var stamps []tuple.Versionstamp
	for i, events := range []int{2, 1, 4, 2} {
		// Two transactions share each database version.
		stamp := binary.BigEndian.AppendUint64(nil, uint64(100+i/2))
		stamp = binary.BigEndian.AppendUint16(stamp, uint16(i%2))
		for ordinal := 3; ordinal < 3+events; ordinal++ {
			position := g.position(3, binary.BigEndian.AppendUint16(slices.Clone(stamp), uint16(ordinal)))
			s, err := g.stamp(3, position)
			if err != nil || !bytes.Equal(s.TransactionVersion[:], stamp) || s.UserVersion != uint16(ordinal) {
				t.Fatalf("position of ordinal %d = %v, %v", ordinal, s, err)
			}
			if _, err := g.stamp(2, position); err == nil {
				t.Fatal("a position of shard 3 is accepted on shard 2")
			}
			stamps = append(stamps, s)
		}
		entry := binary.BigEndian.AppendUint16(stamp, uint16(2+events))
		entry = binary.BigEndian.AppendUint64(entry, uint64(len(stamps)))
		entry = binary.BigEndian.AppendUint16(entry, uint16(events))
		block = append(entry, block...)
	}
	for after := range stamps {
		for end := after + 1; end <= len(stamps); end++ {
			got := make([]tuple.Versionstamp, end-after)
			if err := g.blockPositions(block, uint64(after), got); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, stamps[after:end]) {
				t.Fatalf("versions %d to %d = %v, want %v", after+1, end, got, stamps[after:end])
			}
		}
	}
}

// One transaction takes decisions on distinct streams with at most 256
// events in total.
func TestPacketWidth(t *testing.T) {
	decision := func(typ, id string, events int) *job {
		return &job{r: v.CommitDecisionRequest_builder{StreamType: typ, StreamId: id, Events: make([]*v.DecidedEvent, events)}.Build()}
	}
	for a := range 257 {
		for b := range 257 {
			want := 2
			if a+b > 256 {
				want = 1
			}
			if got := width([]*job{decision("cart", "a", a), decision("cart", "b", b)}, 8); got != want {
				t.Fatalf("decisions of %d and %d events: width %d, want %d", a, b, got, want)
			}
		}
	}
	if got := width([]*job{decision("cart", "a", 1), decision("cart", "a", 1)}, 8); got != 1 {
		t.Errorf("two decisions on one stream: width %d, want 1", got)
	}
	if got := width([]*job{decision("cart", "a", 1), decision("task", "a", 1)}, 8); got != 2 {
		t.Errorf("one ID in two stream types: width %d, want 2", got)
	}
}

// Two commands of one effect do not see each other in one transaction.
func TestPacketWidthOfEffects(t *testing.T) {
	sent := func(stream, id string, effect bool) *job {
		j := &job{r: v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, CommandId: id}.Build()}
		if effect {
			j.r.SetEffect(&v.EffectSource{})
		}
		return j
	}
	for _, c := range []struct {
		first, second *job
		want          int
	}{
		{sent("a", "one", true), sent("b", "one", true), 1},
		{sent("a", "one", true), sent("a", "two", true), 1},
		{sent("a", "one", true), sent("b", "two", true), 2},
		{sent("a", "one", true), sent("b", "one", false), 2},
	} {
		if got := width([]*job{c.first, c.second}, 8); got != c.want {
			t.Errorf("%v and %v: width %d, want %d", c.first.r, c.second.r, got, c.want)
		}
	}
}

// The index may say that a command is absent only when it knows every
// decision of the stream. Otherwise a repeated command would commit twice.
func TestDecisionIndexNeedsEveryDecision(t *testing.T) {
	cart, task := store.StreamRef{Type: "cart", ID: "same"}, store.StreamRef{Type: "task", ID: "same"}
	d := newDecisionIndex(32)
	d.confirm(cart, "second", 2)
	if d.absent(cart, "other", 2) {
		t.Error("absent without the first decision")
	}
	d.confirm(cart, "first", 1)
	if d.absent(cart, "first", 1) || d.absent(cart, "other", 2) {
		t.Error("absent for a known command, or past the known decisions")
	}
	d.confirm(cart, "second", 2)
	if d.absent(cart, "first", 2) || d.absent(cart, "second", 2) || !d.absent(cart, "other", 2) {
		t.Error("want both commands known and the other one absent")
	}
	if d.absent(task, "other", 1) {
		t.Error("a stream of another type borrowed the decisions")
	}
}

func TestPlaceRefusesPositionsItNeverIssued(t *testing.T) {
	g := &gateway{source: "s", shards: 4, log: logposition.New("s", 4, logposition.Started("one"))}
	key := "\x00\x00\x00\x00\x00\x00\x01\x02\x00\x03\x00\x04"
	good := store.Position{Source: "s", Epoch: "one", Shard: 3, Key: key}
	if j, s, err := g.place(good.String()); err != nil || j != 3 || string(s.Bytes()) != key {
		t.Fatalf("place = %d, %v, %v", j, s, err)
	}
	if got := g.position(3, []byte(key)); got != good.String() {
		t.Fatalf("position = %s, want %s", got, good)
	}
	for name, bad := range map[string]store.Position{
		"another source":           {Source: "other", Epoch: "one", Shard: 3, Key: key},
		"another epoch":            {Source: "s", Epoch: "two", Shard: 3, Key: key},
		"a shard it does not have": {Source: "s", Epoch: "one", Shard: 4, Key: key},
		"a short key":              {Source: "s", Epoch: "one", Shard: 3, Key: key[:11]},
		"a long key":               {Source: "s", Epoch: "one", Shard: 3, Key: key + "\x00"},
		"an uncommitted stamp":     {Source: "s", Epoch: "one", Shard: 3, Key: strings.Repeat("\xff", 10) + "\x00\x01"},
		"no stamp":                 {Source: "s", Epoch: "one", Shard: 3, Key: strings.Repeat("\x00", 11) + "\x01"},
	} {
		if _, _, err := g.place(bad.String()); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
	for _, bad := range []string{"", "bad", good.String() + "A"} {
		if _, _, err := g.place(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%q: %v, want InvalidArgument", bad, err)
		}
	}
}
