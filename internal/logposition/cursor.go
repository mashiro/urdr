package logposition

import (
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

// Cursor encodes the last delivered position on every visited shard, with the
// current epoch. Sequence logs have a compact encoding.
func (l Log) Cursor(positions map[int]string) string {
	if len(positions) == 0 {
		return ""
	}
	cursor := store.Position{Source: l.source, Epoch: l.Epoch()}
	if l.format == v.PositionFormat_POSITION_FORMAT_SEQUENCE {
		c := logcursor.Cursor{}
		for j, value := range positions {
			p, _ := l.decode(value)
			c[int16(j)] = p.seq
		}
		cursor.Local = c.Encode()
		return cursor.String()
	}
	var b strings.Builder
	b.WriteString("c1")
	for _, j := range slices.Sorted(maps.Keys(positions)) {
		p, _ := l.decode(positions[j])
		b.WriteByte(byte(j))
		b.WriteString(p.stamp)
	}
	cursor.Local = b.String()
	return cursor.String()
}

// DecodeCursor rejects a cursor of a different log or of an earlier epoch. The
// events that a reader saw before a restore can be gone, so it must decide
// where to start again.
func (l Log) DecodeCursor(cursor string) (map[int]string, error) {
	out := map[int]string{}
	if cursor == "" {
		return out, nil
	}
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid cursor")
	scope, err := store.ParsePosition(cursor)
	if err != nil || scope.Source != l.source {
		return nil, invalid
	}
	if scope.Epoch != l.Epoch() {
		return nil, cellatomic.CursorRestored()
	}
	if l.format == v.PositionFormat_POSITION_FORMAT_SEQUENCE {
		seqs, err := logcursor.Decode(scope.Local)
		if err != nil {
			return nil, invalid
		}
		for j, n := range seqs {
			if int(j) >= l.shards {
				return nil, invalid
			}
			out[int(j)] = l.At(store.EventKey{Shard: j, Seq: n}.String())
		}
	} else {
		data, ok := strings.CutPrefix(scope.Local, "c1")
		if !ok || len(data)%13 != 0 {
			return nil, invalid
		}
		for len(data) > 0 {
			if int(data[0]) >= l.shards {
				return nil, invalid
			}
			out[int(data[0])] = l.At("v1" + data[:13])
			data = data[13:]
		}
	}
	if l.Cursor(out) != cursor {
		return nil, invalid
	}
	return out, nil
}
