// Package logposition interprets the scoped event positions of one cell. It
// knows the shards of the log and the order of the keys, but not what a key
// means to the storage.
package logposition

import (
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Log describes an immutable position namespace.
type Log struct {
	source string
	shards int
}

// New describes the log of a database. Every storage has the same contract for
// its positions and the same limits, see store.Position.
func New(source string, shards int) Log { return Log{source, shards} }

// Parse validates a remote description. A server that claims more shards than a
// log can have is refused before anything visits or allocates them.
func Parse(info *v.PositionInfo) (Log, error) {
	src, n := info.GetSource(), info.GetShards()
	if src == "" || len(src) > store.MaxSource || n < 1 || n > store.MaxShards {
		return Log{}, connect.NewError(connect.CodeDataLoss, "invalid cell position configuration")
	}
	return New(src, int(n)), nil
}

// PositionInfo returns a detached description for HTTP clients.
func (l Log) PositionInfo() *v.PositionInfo {
	return v.PositionInfo_builder{Source: l.source, Shards: uint32(l.shards)}.Build()
}

// Shards returns the number of log shards.
func (l Log) Shards() int { return l.shards }

func (l Log) place(value string) (store.Position, bool) {
	p, err := store.ParsePosition(value)
	return p, err == nil && p.Key != "" && p.Source == l.source && p.Shard < l.shards
}

// ShardOf returns the shard of a position in this log.
func (l Log) ShardOf(value string) (int, error) {
	p, ok := l.place(value)
	if !ok {
		return 0, connect.NewError(connect.CodeInvalidArgument, "invalid position for cell")
	}
	return p.Shard, nil
}

// ComparePositions orders positions only within a single shard.
func (l Log) ComparePositions(a, b string) (int, bool) {
	p, ok := l.place(a)
	if !ok {
		return 0, false
	}
	q, ok := l.place(b)
	if !ok || p.Shard != q.Shard {
		return 0, false
	}
	return strings.Compare(p.Key, q.Key), true
}
