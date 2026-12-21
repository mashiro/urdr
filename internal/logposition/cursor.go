package logposition

import (
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logcursor"
	"github.com/mashiro/urdr/store"
)

// Cursor encodes the last delivered position on every visited shard.
// Sequence logs retain the compact subscription cursor used by PostgreSQL.
func (l Log) Cursor(positions map[int]string) string {
	if len(positions) == 0 {
		return ""
	}
	if l.format == v.PositionFormat_POSITION_FORMAT_SEQUENCE {
		c := logcursor.Cursor{}
		for j, value := range positions {
			p, _ := l.decode(value)
			c[int16(j)] = p.seq
		}
		return store.ScopePosition(l.source, c.Encode())
	}
	var b strings.Builder
	b.WriteString("c1")
	for _, j := range slices.Sorted(maps.Keys(positions)) {
		p, _ := l.decode(positions[j])
		b.WriteByte(byte(j))
		b.WriteString(p.stamp)
	}
	return store.ScopePosition(l.source, b.String())
}

// DecodeCursor rejects a cursor scoped to a different log.
func (l Log) DecodeCursor(cursor string) (map[int]string, error) {
	out := map[int]string{}
	if cursor == "" {
		return out, nil
	}
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid cursor")
	raw, err := store.LocalPosition(l.source, cursor)
	if err != nil {
		return nil, invalid
	}
	if l.format == v.PositionFormat_POSITION_FORMAT_SEQUENCE {
		seqs, err := logcursor.Decode(raw)
		if err != nil {
			return nil, invalid
		}
		for j, n := range seqs {
			if int(j) >= l.shards {
				return nil, invalid
			}
			out[int(j)] = store.ScopePosition(l.source, store.EventKey{Shard: j, Seq: n}.String())
		}
	} else {
		data, ok := strings.CutPrefix(raw, "c1")
		if !ok || len(data)%13 != 0 {
			return nil, invalid
		}
		for len(data) > 0 {
			if int(data[0]) >= l.shards {
				return nil, invalid
			}
			out[int(data[0])] = store.ScopePosition(l.source, "v1"+data[:13])
			data = data[13:]
		}
	}
	if l.Cursor(out) != cursor {
		return nil, invalid
	}
	return out, nil
}
