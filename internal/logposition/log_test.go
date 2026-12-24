package logposition_test

import (
	"math"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/scoped"
	"github.com/mashiro/urdr/store"
)

// logs have the shard counts and order keys of stores that do not exist. Each
// list of keys is in order.
var logs = map[string]struct {
	shards int
	keys   []string
}{
	"one shard, one byte":         {1, []string{"\x00", "\x01", "\x7f", "\x80", "\xff"}},
	"text of any length":          {3, []string{"a", "a\x00", "aa", "ab", "b", strings.Repeat("b", store.MaxKey)}},
	"sparse numbers":              {300, []string{"\x00\x00\x07", "\x00\x01\x00", "\x90\x00\x00"}},
	"the most shards":             {store.MaxShards, []string{strings.Repeat("\x00", 40), strings.Repeat("\x00", 39) + "\x02"}},
	"looks like another position": {2, []string{"0:9", "7:19", "v1\x07abcdefghijkl"}},
}

// both returns the log as the storage process and as an HTTP client has it.
func both(t *testing.T, source string, shards int) map[string]logposition.Log {
	t.Helper()
	direct := logposition.New(source, shards)
	remote, err := logposition.Parse(direct.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	return map[string]logposition.Log{"direct": direct, "remote": remote}
}

func TestPositionsFollowTheOrderKey(t *testing.T) {
	for name, tc := range logs {
		for side, log := range both(t, "shop", tc.shards) {
			t.Run(name+"/"+side, func(t *testing.T) {
				last := tc.shards - 1
				at := func(shard, i int) string {
					return store.Position{Source: "shop", Shard: shard, Key: tc.keys[i]}.String()
				}
				if log.Shards() != tc.shards {
					t.Fatalf("Shards() = %d, want %d", log.Shards(), tc.shards)
				}
				for i := range tc.keys {
					if j, err := log.ShardOf(at(last, i)); err != nil || j != last {
						t.Errorf("ShardOf(%d) = %d, %v; want %d", i, j, err, last)
					}
					for k := range tc.keys {
						want := 0
						if i < k {
							want = -1
						} else if i > k {
							want = 1
						}
						if got, ok := log.ComparePositions(at(last, i), at(last, k)); !ok || got != want {
							t.Errorf("ComparePositions(%d, %d) = %d, %v; want %d", i, k, got, ok, want)
						}
					}
				}
				if last > 0 {
					if _, ok := log.ComparePositions(at(last, 0), at(0, 1)); ok {
						t.Error("compared positions of two shards")
					}
				}
				good := at(last, 0)
				for name, bad := range map[string]string{
					"empty":          "",
					"text":           "bad",
					"another source": store.Position{Source: "store", Shard: last, Key: tc.keys[0]}.String(),
					"beyond the log": store.Position{Source: "shop", Shard: tc.shards, Key: tc.keys[0]}.String(),
					"cut":            good[:len(good)-1],
					"longer":         good + "A",
					"a cursor":       log.Cursor(map[int]string{last: good}),
				} {
					if _, err := log.ShardOf(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
						t.Errorf("ShardOf accepted %s: %v", name, err)
					}
					if _, ok := log.ComparePositions(good, bad); ok {
						t.Errorf("compared with %s", name)
					}
					if _, ok := log.ComparePositions(bad, good); ok {
						t.Errorf("compared %s", name)
					}
				}
			})
		}
	}
}

func TestCursorKeepsEveryVisitedShard(t *testing.T) {
	for name, tc := range logs {
		sides := both(t, "shop", tc.shards)
		t.Run(name, func(t *testing.T) {
			positions := map[int]string{}
			for i, shard := range []int{0, tc.shards / 2, tc.shards - 1} {
				positions[shard] = store.Position{Source: "shop", Shard: shard, Key: tc.keys[i%len(tc.keys)]}.String()
			}
			cursor := sides["direct"].Cursor(positions)
			if again := sides["remote"].Cursor(positions); again != cursor {
				t.Errorf("two cursors for the same positions: %q and %q", cursor, again)
			}
			got, err := sides["remote"].DecodeCursor(cursor)
			if err != nil || len(got) != len(positions) {
				t.Fatalf("DecodeCursor = %v, %v; want %v", got, err, positions)
			}
			for shard, want := range positions {
				if got[shard] != want {
					t.Errorf("shard %d is at %q, want %q", shard, got[shard], want)
				}
			}
			bad := map[string]string{
				"text":       "bad",
				"a position": positions[0],
				"longer":     cursor + "A",
			}
			for n := 1; n < min(len(cursor), 200); n++ {
				bad["cut "+cursor[:n]] = cursor[:n]
			}
			for name, bad := range bad {
				if _, err := sides["remote"].DecodeCursor(bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Errorf("accepted %s: %v", name, err)
				}
			}
			for name, other := range map[string]logposition.Log{
				"another source": logposition.New("store", tc.shards),
				"a smaller log":  logposition.New("shop", tc.shards-1),
			} {
				if _, err := other.DecodeCursor(cursor); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Errorf("%s accepted the cursor: %v", name, err)
				}
			}
		})
	}
}

// A cursor has one text. Another text for the same positions, or two positions
// on a shard, does not come from Cursor even with a valid checksum.
func TestDecodeCursorRefusesAnotherText(t *testing.T) {
	log := logposition.New("shop", 4)
	if got := scoped.Encode("w1", "shop", []byte("\x01\x01a\x02\x01b")); got != log.Cursor(map[int]string{
		1: store.Position{Source: "shop", Shard: 1, Key: "a"}.String(),
		2: store.Position{Source: "shop", Shard: 2, Key: "b"}.String(),
	}) {
		t.Fatalf("a cursor is not %q", got)
	}
	for name, body := range map[string]string{
		"a repeated shard":       "\x01\x01a\x01\x01b",
		"the first shard twice":  "\x00\x01a\x00\x01a",
		"shards out of order":    "\x02\x01b\x01\x01a",
		"the first shard last":   "\x01\x01a\x00\x01a",
		"a longer number":        "\x81\x00\x01a",
		"a key without bytes":    "\x01\x00",
		"a key that ends early":  "\x01\x02a",
		"a shard without a key":  "\x01",
		"a shard not in the log": "\x04\x01a",
		"a key that is too long": "\x01\x80\x02" + strings.Repeat("a", store.MaxKey+1),
	} {
		if got, err := log.DecodeCursor(scoped.Encode("w1", "shop", []byte(body))); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, %v, want InvalidArgument", name, got, err)
		}
	}
}

// A cursor has each shard once, in order, so the first entry that breaks this
// is the last one to read. Otherwise the length of the text would decide how
// many positions are made of it.
func TestDecodeCursorStopsAtTheFirstEntryOutOfOrder(t *testing.T) {
	log := logposition.New("shop", store.MaxShards)
	for name, pair := range map[string]string{
		"the first shard again": "\x00\x01a\x00\x01a",
		"a shard again":         "\x05\x01a\x05\x01b",
		"an earlier shard":      "\x05\x01a\x04\x01a",
	} {
		allocs := func(entries int) float64 {
			cursor := scoped.Encode("w1", "shop", []byte(strings.Repeat(pair, entries/2)))
			return testing.AllocsPerRun(5, func() {
				if got, err := log.DecodeCursor(cursor); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Errorf("%s: %v, %v, want InvalidArgument", name, got, err)
				}
			})
		}
		if few, many := allocs(2), allocs(20_000); many > few+10 {
			t.Errorf("%s: %v allocations for 20,000 entries and %v for 2", name, many, few)
		}
	}
}

func TestEmptyCursorStartsAtTheBeginning(t *testing.T) {
	log := logposition.New("shop", 4)
	if got := log.Cursor(nil); got != "" {
		t.Errorf("cursor of no positions = %q", got)
	}
	if got, err := log.DecodeCursor(""); err != nil || len(got) != 0 {
		t.Errorf("DecodeCursor of nothing = %v, %v", got, err)
	}
}

func TestParseRefusesAnImpossibleLog(t *testing.T) {
	for name, info := range map[string]*v.PositionInfo{
		"nothing":         nil,
		"no source":       v.PositionInfo_builder{Shards: 4}.Build(),
		"no shards":       v.PositionInfo_builder{Source: "shop"}.Build(),
		"too many shards": v.PositionInfo_builder{Source: "shop", Shards: store.MaxShards + 1}.Build(),
		"endless shards":  v.PositionInfo_builder{Source: "shop", Shards: math.MaxUint32}.Build(),
		"a long source":   v.PositionInfo_builder{Source: strings.Repeat("s", store.MaxSource+1), Shards: 4}.Build(),
	} {
		if _, err := logposition.Parse(info); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("Parse accepted %s: %v", name, err)
		}
	}
}
