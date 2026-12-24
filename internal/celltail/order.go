package celltail

import (
	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
)

// Ends returns the last position of each shard that a capture found events on.
func Ends(log logposition.Log, cuts []*v.ReplayCut) (map[int]string, error) {
	ends := make(map[int]string, len(cuts))
	for _, cut := range cuts {
		if cut.GetEndPosition() == "" {
			continue
		}
		j := int(cut.GetShard())
		if at, err := log.ShardOf(cut.GetEndPosition()); err != nil || at != j {
			return nil, connect.NewError(connect.CodeDataLoss, "a shard ends at a position outside it")
		}
		if ends[j] != "" {
			return nil, connect.NewError(connect.CodeDataLoss, "a shard has two ends")
		}
		ends[j] = cut.GetEndPosition()
	}
	return ends, nil
}

// Next returns where to read on after a page that was asked for the events
// after the position after, through end. A page that repeats, reorders or
// passes positions is refused as a whole, because its reader could not tell
// which events it has. So is one that would make the reader ask forever.
func Next(log logposition.Log, after, end string, page *v.ReadReplayResponse) (string, error) {
	at := after
	for _, rec := range page.GetRecords() {
		if !within(log, at, rec.GetPosition(), end) {
			return "", connect.NewError(connect.CodeDataLoss, "an event is out of place in the log")
		}
		at = rec.GetPosition()
	}
	next := page.GetNextPosition()
	if page.GetDone() && next != end {
		return "", connect.NewError(connect.CodeDataLoss, "the last page stops before the end of the shard")
	}
	if next == after || next != at && !within(log, at, next, end) {
		return "", connect.NewError(connect.CodeDataLoss, "a page of the log made no progress")
	}
	return next, nil
}

// within reports whether next comes after the position after and not after end,
// all on the shard of end.
func within(log logposition.Log, after, next, end string) bool {
	if cmp, ok := log.ComparePositions(next, end); !ok || cmp > 0 {
		return false
	}
	if after == "" {
		return true
	}
	cmp, ok := log.ComparePositions(after, next)
	return ok && cmp < 0
}
