package logposition_test

import (
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// logs are the two formats, each with a function that returns the local
// position of the nth event of a shard.
var logs = map[string]struct {
	open  func(source string, shards int, h logposition.History) logposition.Log
	local func(shard, n int) string
}{
	"sequence": {logposition.Sequence, func(shard, n int) string {
		return store.EventKey{Shard: int16(shard), Seq: uint64(n)}.String()
	}},
	"versionstamp": {logposition.Versionstamp, func(shard, n int) string {
		return "v1" + string([]byte{byte(shard), 0, 0, 0, 0, 0, 0, 0, 0, byte(n), 0, 0, 0})
	}},
}

func at(epoch, local string) string {
	return store.Position{Source: "shop", Epoch: epoch, Local: local}.String()
}

// Two restores of one backup keep the events up to 10. Each copy then gets its
// own event 11.
func TestTwoRestoresOfOneBackup(t *testing.T) {
	for name, format := range logs {
		t.Run(name, func(t *testing.T) {
			ends := []string{format.local(0, 10), ""}
			before := format.open("shop", 2, logposition.Started("first"))
			left := format.open("shop", 2, before.History().Restored("left", ends))
			right := format.open("shop", 2, before.History().Restored("right", ends))
			kept, next := format.local(0, 10), format.local(0, 11)
			for _, l := range []logposition.Log{before, left, right} {
				if err := l.Validate(); err != nil {
					t.Fatal(err)
				}
				if got := l.At(kept); got != at("first", kept) {
					t.Fatalf("the kept event became %q", got)
				}
				if cmp, ok := l.ComparePositions(l.At(kept), l.At(next)); !ok || cmp >= 0 {
					t.Fatal("order in one history:", cmp, ok)
				}
			}
			ids := map[string]bool{before.At(next): true, left.At(next): true, right.At(next): true}
			if len(ids) != 3 {
				t.Fatal("different events share an ID:", ids)
			}
			for _, lost := range []string{before.At(next), left.At(next)} {
				if _, err := right.ShardOf(lost); connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Errorf("took the position of an event that the restore removed: %v", err)
				}
				if _, ok := right.ComparePositions(right.At(kept), lost); ok {
					t.Error("compared positions of two histories")
				}
			}
			// A shard without events keeps none of the first epoch.
			if got := right.At(format.local(1, 1)); got != at("right", format.local(1, 1)) {
				t.Errorf("first event of an empty shard = %q", got)
			}
			if _, err := right.ShardOf(at("right", kept)); err == nil {
				t.Error("took the new epoch for a kept event")
			}
		})
	}
}

func TestCursorEndsWithItsEpoch(t *testing.T) {
	for name, format := range logs {
		t.Run(name, func(t *testing.T) {
			before := format.open("shop", 2, logposition.Started("first"))
			seen := map[int]string{0: before.At(format.local(0, 5))}
			cursor := before.Cursor(seen)
			if got, err := before.DecodeCursor(cursor); err != nil || got[0] != seen[0] || len(got) != 1 {
				t.Fatal(got, err)
			}
			after := format.open("shop", 2, before.History().Restored("second", []string{format.local(0, 10), ""}))
			if _, err := after.DecodeCursor(cursor); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatal("took a cursor from before the restore:", err)
			}
			seen[1] = after.At(format.local(1, 1))
			got, err := after.DecodeCursor(after.Cursor(seen))
			if err != nil || got[0] != seen[0] || got[1] != seen[1] {
				t.Fatal(got, err)
			}
		})
	}
}

func TestDescriptionCarriesTheHistory(t *testing.T) {
	for name, format := range logs {
		t.Run(name, func(t *testing.T) {
			history := logposition.Started("first").
				Restored("second", []string{format.local(0, 3), ""}).
				Restored("third", []string{format.local(0, 3), format.local(1, 4)})
			l := format.open("shop", 2, history)
			got, err := logposition.Parse(l.PositionInfo())
			if err != nil || !proto.Equal(got.PositionInfo(), l.PositionInfo()) || got.Epoch() != "third" {
				t.Fatal(got, err)
			}
			for n, epoch := range map[string]string{format.local(0, 3): "first", format.local(1, 4): "second", format.local(0, 4): "third"} {
				if got := got.At(n); got != at(epoch, n) {
					t.Errorf("At(%q) = %q, want epoch %s", n, got, epoch)
				}
			}
			for name, bad := range map[string]logposition.History{
				"no epoch":         {},
				"repeated epoch":   history.Restored("first", []string{format.local(0, 3), format.local(1, 4)}),
				"moved back":       history.Restored("fourth", []string{format.local(0, 2), format.local(1, 4)}),
				"lost a shard":     history.Restored("fourth", []string{"", format.local(1, 4)}),
				"wrong shard":      history.Restored("fourth", []string{format.local(1, 3), format.local(1, 4)}),
				"number of shards": history.Restored("fourth", []string{format.local(0, 3)}),
				"garbage":          history.Restored("fourth", []string{"x", format.local(1, 4)}),
			} {
				if err := format.open("shop", 2, bad).Validate(); err == nil {
					t.Errorf("accepted a history with %s", name)
				}
			}
		})
	}
}
