package store

import (
	"cmp"
	"fmt"
	"hash/fnv"
	"slices"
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
// Scoped positions are accepted for diagnostics without validating the source.
// Validate with LocalPosition before using them against a database.
// An empty string returns the zero EventKey and nil error.
func ParseEventKey(s string) (EventKey, error) {
	if strings.HasPrefix(s, "s1.") {
		_, local, err := PositionSource(s)
		if err != nil {
			return EventKey{}, err
		}
		s = local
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

// FormatToken encodes the last event of each stream a command wrote into a
// canonical compact consistency token (e.g. "17:40291" or "17:40291,42:8810"),
// in the order of the shards and their sequences. Zero keys are ignored.
func FormatToken(keys ...EventKey) string {
	keys = slices.DeleteFunc(slices.Clone(keys), EventKey.IsZero)
	slices.SortFunc(keys, func(a, b EventKey) int {
		return cmp.Or(cmp.Compare(a.Shard, b.Shard), cmp.Compare(a.Seq, b.Seq))
	})
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k.String()
	}
	return strings.Join(parts, ",")
}

// ParseToken parses a consistency token into its shard event keys.
// Scoped tokens are accepted for diagnostics; this does not validate their source.
// Use LocalPosition before using keys against a database. An empty string returns nil, nil.
func ParseToken(s string) ([]EventKey, error) {
	if strings.HasPrefix(s, "s1.") {
		_, local, err := PositionSource(s)
		if err != nil {
			return nil, err
		}
		s = local
	}
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	keys := make([]EventKey, 0, len(parts))
	for _, p := range parts {
		k, err := ParseEventKey(p)
		if err != nil {
			return nil, fmt.Errorf("urdr: invalid token %q: %w", s, err)
		}
		if k.IsZero() {
			return nil, fmt.Errorf("urdr: invalid token %q: empty entry", s)
		}
		keys = append(keys, k)
	}
	return keys, nil
}
