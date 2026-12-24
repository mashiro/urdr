package store

import (
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
)

// DefaultShards is the default number of logical event log shards.
const DefaultShards = 64

// Shard maps a stream deterministically to a logical shard in [0, shards).
func Shard(stream StreamRef, shards int) int16 {
	if shards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(stream.Type))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(stream.ID))
	return int16(h.Sum32() % uint32(shards))
}

// EventKey uniquely addresses a stored event in the sharded event log by
// its logical shard and contiguous per-shard sequence number (starting at 1).
type EventKey struct {
	Shard int16
	Seq   uint64
}

// IsZero reports whether k is the unset event key (Seq == 0).
func (k EventKey) IsZero() bool { return k.Seq == 0 }

// String formats k as "<shard>:<seq>", or "" when zero.
func (k EventKey) String() string {
	if k.Seq == 0 {
		return ""
	}
	return strconv.Itoa(int(k.Shard)) + ":" + strconv.FormatUint(k.Seq, 10)
}

// ParseEventKey parses an event key formatted as "<shard>:<seq>".
// It also reads a whole Position, without validating its source and epoch. The
// caller validates them before it uses the key against a database.
// An empty string returns the zero EventKey and nil error.
func ParseEventKey(s string) (EventKey, error) {
	if strings.HasPrefix(s, positionFormat) {
		p, err := ParsePosition(s)
		if err != nil {
			return EventKey{}, err
		}
		s = p.Local
	}
	if s == "" {
		return EventKey{}, nil
	}
	shardStr, seqStr, ok := strings.Cut(s, ":")
	if !ok || shardStr == "" || seqStr == "" {
		return EventKey{}, fmt.Errorf("urdr: invalid event key %q", s)
	}
	sh, err := strconv.ParseInt(shardStr, 10, 16)
	if err != nil || sh < 0 {
		return EventKey{}, fmt.Errorf("urdr: invalid event key shard %q: %w", s, err)
	}
	seq, err := strconv.ParseUint(seqStr, 10, 64)
	if err != nil || seq == 0 {
		return EventKey{}, fmt.Errorf("urdr: invalid event key seq %q", s)
	}
	return EventKey{Shard: int16(sh), Seq: seq}, nil
}
