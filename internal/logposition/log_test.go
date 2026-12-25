package logposition_test

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
	direct := logposition.New(source, shards, logposition.Started("first"))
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
					return store.Position{Source: "shop", Epoch: "first", Shard: shard, Key: tc.keys[i]}.String()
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
					"another source": store.Position{Source: "store", Epoch: "first", Shard: last, Key: tc.keys[0]}.String(),
					"beyond the log": store.Position{Source: "shop", Epoch: "first", Shard: tc.shards, Key: tc.keys[0]}.String(),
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
				positions[shard] = store.Position{Source: "shop", Epoch: "first", Shard: shard, Key: tc.keys[i%len(tc.keys)]}.String()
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
				"another source": logposition.New("store", tc.shards, logposition.Started("first")),
				"a smaller log":  logposition.New("shop", tc.shards-1, logposition.Started("first")),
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
	log := logposition.New("shop", 4, logposition.Started("first"))
	if got := scoped.Encode("w2", "shop", []byte("\x05first\x01\x01a\x02\x01b")); got != log.Cursor(map[int]string{
		1: store.Position{Source: "shop", Epoch: "first", Shard: 1, Key: "a"}.String(),
		2: store.Position{Source: "shop", Epoch: "first", Shard: 2, Key: "b"}.String(),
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
		if got, err := log.DecodeCursor(scoped.Encode("w2", "shop", []byte("\x05first"+body))); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: %v, %v, want InvalidArgument", name, got, err)
		}
	}
}

// No epoch has such a name, so the cursor is not one from before a restore.
func TestDecodeCursorRefusesAnImpossibleEpoch(t *testing.T) {
	log := logposition.New("shop", 4, logposition.Started("first"))
	for name, body := range map[string]string{"too long": "\x0e" + strings.Repeat("e", store.MaxEpoch+1), "empty": "\x00", "cut": "\x05firs", "missing": ""} {
		_, err := log.DecodeCursor(scoped.Encode("w2", "shop", []byte(body)))
		if connect.CodeOf(err) != connect.CodeInvalidArgument || cellatomic.IsCursorRestored(err) {
			t.Errorf("%s: %v, want InvalidArgument", name, err)
		}
	}
}

// A cursor has each shard once, in order, so the first entry that breaks this
// is the last one to read. Otherwise the length of the text would decide how
// many positions are made of it.
func TestDecodeCursorStopsAtTheFirstEntryOutOfOrder(t *testing.T) {
	log := logposition.New("shop", store.MaxShards, logposition.Started("first"))
	for name, pair := range map[string]string{
		"the first shard again": "\x00\x01a\x00\x01a",
		"a shard again":         "\x05\x01a\x05\x01b",
		"an earlier shard":      "\x05\x01a\x04\x01a",
	} {
		allocs := func(entries int) float64 {
			cursor := scoped.Encode("w2", "shop", []byte("\x05first"+strings.Repeat(pair, entries/2)))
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
	log := logposition.New("shop", 4, logposition.Started("first"))
	if got := log.Cursor(nil); got != "" {
		t.Errorf("cursor of no positions = %q", got)
	}
	if got, err := log.DecodeCursor(""); err != nil || len(got) != 0 {
		t.Errorf("DecodeCursor of nothing = %v, %v", got, err)
	}
}

func TestParseRefusesAnImpossibleLog(t *testing.T) {
	past := func(shards uint32, epoch string, ends ...[]byte) *v.PositionInfo {
		return v.PositionInfo_builder{Source: "shop", Epoch: "second", Shards: shards, PastEpochs: []*v.PastEpoch{v.PastEpoch_builder{Epoch: epoch, Ends: ends}.Build()}}.Build()
	}
	if _, err := logposition.Parse(past(1, strings.Repeat("e", store.MaxEpoch), bytes.Repeat([]byte{1}, store.MaxKey))); err != nil {
		t.Errorf("Parse refused the longest names: %v", err)
	}
	for name, info := range map[string]*v.PositionInfo{
		"nothing":         nil,
		"no source":       v.PositionInfo_builder{Shards: 4, Epoch: "first"}.Build(),
		"no epoch":        v.PositionInfo_builder{Source: "shop", Shards: 4}.Build(),
		"no shards":       v.PositionInfo_builder{Source: "shop", Epoch: "first"}.Build(),
		"too many shards": v.PositionInfo_builder{Source: "shop", Epoch: "first", Shards: store.MaxShards + 1}.Build(),
		"endless shards":  v.PositionInfo_builder{Source: "shop", Epoch: "first", Shards: math.MaxUint32}.Build(),
		"a long source":   v.PositionInfo_builder{Source: strings.Repeat("s", store.MaxSource+1), Epoch: "first", Shards: 4}.Build(),
		"a long epoch":    v.PositionInfo_builder{Source: "shop", Epoch: strings.Repeat("e", store.MaxEpoch+1), Shards: 4}.Build(),
		"a short past":    past(4, "first", []byte{1}),
		"a long past":     past(1, "first", []byte{1}, []byte{1}),
		"a long old name": past(1, strings.Repeat("e", store.MaxEpoch+1), []byte{1}),
		"a long end":      past(1, "first", bytes.Repeat([]byte{1}, store.MaxKey+1)),
	} {
		if _, err := logposition.Parse(info); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("Parse accepted %s: %v", name, err)
		}
	}
}

// A client compares positions without a call, whatever the number of shards.
func TestLogWithTheMostShards(t *testing.T) {
	last := store.MaxShards - 1
	for side, log := range both(t, "shop", store.MaxShards) {
		a, b := log.At(last, "a"), log.At(last, "b")
		if cmp, ok := log.ComparePositions(a, b); !ok || cmp != -1 {
			t.Errorf("%s: ComparePositions = %d, %v", side, cmp, ok)
		}
		if j, err := log.ShardOf(b); err != nil || j != last {
			t.Errorf("%s: ShardOf = %d, %v", side, j, err)
		}
		if got, err := log.DecodeCursor(log.Cursor(map[int]string{last: a})); err != nil || got[last] != a {
			t.Errorf("%s: DecodeCursor = %v, %v", side, got, err)
		}
	}
}

// Two restores of one backup keep the events up to the third key. Each copy then
// gets its own next event, at the same place.
func TestTwoRestoresOfOneBackup(t *testing.T) {
	keys := []string{"\x00", "a", "a\x00\xff", "b", "c"}
	kept, next := keys[2], keys[3]
	id := func(epoch string, shard int, key string) string {
		return store.Position{Source: "shop", Epoch: epoch, Shard: shard, Key: key}.String()
	}
	first := logposition.Started("first")
	ends := []string{kept, ""}
	before := both(t, "shop", 2)
	for side := range before {
		t.Run(side, func(t *testing.T) {
			open := func(h logposition.History) logposition.Log {
				t.Helper()
				l := logposition.New("shop", 2, h)
				if err := l.Validate(); err != nil {
					t.Fatal(err)
				}
				if side == "remote" {
					l, _ = logposition.Parse(l.PositionInfo())
				}
				return l
			}
			before, left, right := open(first), open(first.Restored("left", ends)), open(first.Restored("right", ends))
			for _, l := range []logposition.Log{before, left, right} {
				for _, key := range keys[:3] {
					if got := l.At(0, key); got != id("first", 0, key) {
						t.Errorf("the kept event %q became %q", key, got)
					}
				}
				if cmp, ok := l.ComparePositions(l.At(0, kept), l.At(0, next)); !ok || cmp >= 0 {
					t.Error("order in one history:", cmp, ok)
				}
			}
			if ids := map[string]bool{before.At(0, next): true, left.At(0, next): true, right.At(0, next): true}; len(ids) != 3 {
				t.Error("different events share an ID:", ids)
			}
			for _, lost := range []string{before.At(0, next), left.At(0, next)} {
				if _, err := right.ShardOf(lost); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Errorf("took the position of an event that the restore removed: %v", err)
				}
				if _, ok := right.ComparePositions(right.At(0, kept), lost); ok {
					t.Error("compared positions of two histories")
				}
			}
			// A shard without events keeps none of the first epoch.
			if got := right.At(1, "\x00"); got != id("right", 1, "\x00") {
				t.Errorf("first event of an empty shard = %q", got)
			}
			if _, err := right.ShardOf(id("right", 0, kept)); err == nil {
				t.Error("took the new epoch for a kept event")
			}
			if !right.EndsAfter(0, "a") || right.EndsAfter(0, kept) || !right.EndsAfter(0, "") || right.EndsAfter(1, "") || before.EndsAfter(0, "") {
				t.Error("EndsAfter does not follow the end of the past epoch")
			}

			seen := map[int]string{0: before.At(0, "a")}
			cursor := before.Cursor(seen)
			if _, err := right.DecodeCursor(cursor); connect.CodeOf(err) != connect.CodeInvalidArgument || !cellatomic.IsCursorRestored(err) {
				t.Error("a cursor from before the restore:", err)
			}
			seen[1] = right.At(1, "\x00")
			if got, err := right.DecodeCursor(right.Cursor(seen)); err != nil || got[0] != seen[0] || got[1] != seen[1] {
				t.Error("a new cursor:", got, err)
			}
		})
	}
}

func TestDescriptionCarriesTheHistory(t *testing.T) {
	history := logposition.Started("first").Restored("second", []string{"b\xff", ""}).Restored("third", []string{"b\xff", "\x80"})
	l := logposition.New("shop", 2, history)
	got, err := logposition.Parse(l.PositionInfo())
	if err != nil || !proto.Equal(got.PositionInfo(), l.PositionInfo()) || got.Epoch() != "third" || !got.Restored() {
		t.Fatal(got, err)
	}
	for _, at := range []store.Position{{Shard: 0, Key: "b\xff", Epoch: "first"}, {Shard: 1, Key: "\x80", Epoch: "second"}, {Shard: 0, Key: "c", Epoch: "third"}, {Shard: 1, Key: "\x80\x00", Epoch: "third"}} {
		if epoch := got.EpochAt(at.Shard, at.Key); epoch != at.Epoch {
			t.Errorf("EpochAt(%d, %q) = %s, want %s", at.Shard, at.Key, epoch, at.Epoch)
		}
	}
	for name, bad := range map[string]logposition.History{
		"no epoch":         {},
		"an empty epoch":   history.Restored("", []string{"c", "\x80"}),
		"repeated epoch":   history.Restored("first", []string{"c", "\x80"}),
		"moved back":       history.Restored("fourth", []string{"b", "\x80"}),
		"lost a shard":     history.Restored("fourth", []string{"", "\x80"}),
		"number of shards": history.Restored("fourth", []string{"c"}),
		"no end":           append(history[:2:2], logposition.Epoch{ID: "fourth"}, logposition.Epoch{ID: "fifth"}),
		"an ended last":    history[:2],
	} {
		if err := logposition.New("shop", 2, bad).Validate(); err == nil {
			t.Errorf("accepted a history with %s", name)
		}
	}
}

func TestLostEvents(t *testing.T) {
	// The second restore kept nothing of the second epoch on shard 1.
	log := logposition.New("shop", 2, logposition.Started("first").Restored("second", []string{"c", "c"}).Restored("third", []string{"f", "c"}))
	at := func(epoch string, shard int, key string) string {
		return store.Position{Source: "shop", Epoch: epoch, Shard: shard, Key: key}.String()
	}
	for name, tc := range map[string]struct {
		position      string
		lost, invalid bool
	}{
		"kept":                        {position: at("first", 0, "c")},
		"kept in the second epoch":    {position: at("second", 0, "e")},
		"removed":                     {position: at("first", 0, "d"), lost: true},
		"removed where another epoch": {position: at("second", 1, "d"), lost: true},
		"an epoch after the backup":   {position: at("other", 0, "a"), lost: true},
		"before its epoch began":      {position: at("second", 0, "b"), invalid: true},
		"in the epoch without events": {position: at("third", 0, "g"), invalid: true},
		"another shard count":         {position: at("other", 2, "a"), invalid: true},
		"another source":              {position: store.Position{Source: "store", Epoch: "other", Key: "a"}.String(), invalid: true},
		"text that is not a position": {position: "bad", invalid: true},
	} {
		lost, err := log.Lost(tc.position)
		if lost != tc.lost || (connect.CodeOf(err) == connect.CodeInvalidArgument) != tc.invalid || (err != nil) != tc.invalid {
			t.Errorf("%s: lost %v, %v", name, lost, err)
		}
	}
}
