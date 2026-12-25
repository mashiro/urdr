package logposition

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/scoped"
	"github.com/mashiro/urdr/store"
)

const cursorFormat = "w2"

// Cursor encodes the last delivered position on every visited shard, with the
// current epoch. It panics for a position that is not on that shard of the log.
func (l Log) Cursor(positions map[int]string) string {
	if len(positions) == 0 {
		return ""
	}
	body := append(binary.AppendUvarint(nil, uint64(len(l.Epoch()))), l.Epoch()...)
	for _, j := range slices.Sorted(maps.Keys(positions)) {
		p, err := l.Place(positions[j])
		if err != nil || p.Shard != j {
			panic(fmt.Sprintf("urdr: a cursor has no position on shard %d", j))
		}
		body = binary.AppendUvarint(body, uint64(j))
		body = binary.AppendUvarint(body, uint64(len(p.Key)))
		body = append(body, p.Key...)
	}
	return scoped.Encode(cursorFormat, l.source, body)
}

// DecodeCursor rejects a damaged cursor and one of a different log or of an
// earlier epoch. The events that a reader saw before a restore can be gone, so
// it must decide where to start again. A process from before the restore takes
// a new cursor for an old one, so the caller asks the storage before it returns
// CursorRestored.
func (l Log) DecodeCursor(cursor string) (map[int]string, error) {
	out := map[int]string{}
	if cursor == "" {
		return out, nil
	}
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid cursor")
	source, body, ok := scoped.Decode(cursorFormat, cursor)
	if !ok || source != l.source {
		return nil, invalid
	}
	size, n := binary.Uvarint(body)
	if n <= 0 || size == 0 || size > uint64(min(len(body)-n, store.MaxEpoch)) {
		return nil, invalid
	}
	epoch, body := string(body[n:n+int(size)]), body[n+int(size):]
	if epoch != l.Epoch() {
		return nil, cellatomic.CursorRestored()
	}
	for last := -1; len(body) > 0; {
		shard, n := binary.Uvarint(body)
		if n <= 0 || shard >= uint64(l.shards) || int(shard) <= last {
			return nil, invalid
		}
		last = int(shard)
		body = body[n:]
		size, n := binary.Uvarint(body)
		if n <= 0 || size == 0 || size > uint64(min(len(body)-n, store.MaxKey)) {
			return nil, invalid
		}
		out[int(shard)] = l.At(int(shard), string(body[n:n+int(size)]))
		body = body[n+int(size):]
	}
	// There is one text for the same positions.
	if l.Cursor(out) != cursor {
		return nil, invalid
	}
	return out, nil
}
