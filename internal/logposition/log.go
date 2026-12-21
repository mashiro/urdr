// Package logposition interprets the scoped event positions of one cell.
package logposition

import (
	"cmp"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Log describes an immutable position namespace.
type Log struct {
	source string
	shards int
	format v.PositionFormat
}

// Sequence describes a log with contiguous per-shard event numbers.
func Sequence(source string, shards int) Log {
	return Log{source, shards, v.PositionFormat_POSITION_FORMAT_SEQUENCE}
}

// Versionstamp describes a log ordered by transaction stamp and event index.
func Versionstamp(source string, shards int) Log {
	return Log{source, shards, v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP}
}

// Parse validates a remote description without retaining caller-owned data.
func Parse(info *v.PositionInfo) (Log, error) {
	src, n := info.GetSource(), int(info.GetShards())
	if src != "" && n > 0 {
		if info.GetFormat() == v.PositionFormat_POSITION_FORMAT_SEQUENCE && n <= 1<<15 {
			return Sequence(src, n), nil
		}
		if info.GetFormat() == v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP && n <= 256 {
			return Versionstamp(src, n), nil
		}
	}
	return Log{}, connect.NewError(connect.CodeDataLoss, "invalid cell position configuration")
}

// PositionInfo returns a detached description for HTTP clients.
func (l Log) PositionInfo() *v.PositionInfo {
	return v.PositionInfo_builder{Source: l.source, Shards: uint32(l.shards), Format: l.format}.Build()
}

// Shards returns the number of log shards.
func (l Log) Shards() int { return l.shards }

type position struct {
	shard int
	seq   uint64
	stamp string
}

func (l Log) decode(value string) (position, bool) {
	local, err := store.LocalPosition(l.source, value)
	if err != nil || local == "" || store.ScopePosition(l.source, local) != value {
		return position{}, false
	}
	if l.format == v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP {
		if len(local) != 15 || !strings.HasPrefix(local, "v1") || int(local[2]) >= l.shards {
			return position{}, false
		}
		return position{shard: int(local[2]), stamp: local[3:]}, true
	}
	key, err := store.ParseEventKey(local)
	if err != nil || int(key.Shard) >= l.shards || key.String() != local {
		return position{}, false
	}
	return position{shard: int(key.Shard), seq: key.Seq}, true
}

// ShardOf returns the shard of a position in this log.
func (l Log) ShardOf(value string) (int, error) {
	p, ok := l.decode(value)
	if !ok {
		return 0, connect.NewError(connect.CodeInvalidArgument, "invalid position for cell")
	}
	return p.shard, nil
}

// ComparePositions orders positions only within a single shard.
func (l Log) ComparePositions(a, b string) (int, bool) {
	p, ok := l.decode(a)
	if !ok {
		return 0, false
	}
	q, ok := l.decode(b)
	if !ok || p.shard != q.shard {
		return 0, false
	}
	if p.stamp != "" {
		return strings.Compare(p.stamp, q.stamp), true
	}
	return cmp.Compare(p.seq, q.seq), true
}
