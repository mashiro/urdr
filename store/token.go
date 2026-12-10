package store

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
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

// FormatToken encodes one or more event keys into a canonical compact
// consistency token (e.g. "17:40291" or "17:40291,42:8810"). Duplicate
// shards keep the highest sequence number. Zero keys are ignored.
func FormatToken(keys ...EventKey) string {
	if len(keys) == 0 {
		return ""
	}
	if len(keys) == 1 {
		return keys[0].String()
	}
	byShard := make(map[int16]uint64, len(keys))
	for _, k := range keys {
		if k.Seq == 0 {
			continue
		}
		if k.Seq > byShard[k.Shard] {
			byShard[k.Shard] = k.Seq
		}
	}
	if len(byShard) == 0 {
		return ""
	}
	shards := slices.Sorted(maps.Keys(byShard))
	var b strings.Builder
	for i, sh := range shards {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(int(sh)))
		b.WriteByte(':')
		b.WriteString(strconv.FormatUint(byShard[sh], 10))
	}
	return b.String()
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

// Cursor holds the last sequence number seen on each shard for log
// subscriptions and watches. Shards not present in the map start at 0.
type Cursor map[int16]uint64

// Clone returns a copy of c.
func (c Cursor) Clone() Cursor {
	if len(c) == 0 {
		return Cursor{}
	}
	out := make(Cursor, len(c))
	maps.Copy(out, c)
	return out
}

// Encode encodes c into a compact opaque base64url string. An empty cursor
// encodes to "".
func (c Cursor) Encode() string {
	if len(c) == 0 {
		return ""
	}
	shards := make([]int16, 0, len(c))
	for sh, seq := range c {
		if seq > 0 {
			shards = append(shards, sh)
		}
	}
	if len(shards) == 0 {
		return ""
	}
	slices.Sort(shards)
	buf := make([]byte, 0, 1+len(shards)*6)
	buf = append(buf, 1) // format version 1
	var tmp [binary.MaxVarintLen64]byte
	for _, sh := range shards {
		n := binary.PutUvarint(tmp[:], uint64(sh))
		buf = append(buf, tmp[:n]...)
		n = binary.PutUvarint(tmp[:], c[sh])
		buf = append(buf, tmp[:n]...)
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}

// DecodeCursor decodes an opaque subscription cursor produced by Cursor.Encode.
// Scoped cursors are decoded for diagnostics without validating their source.
// Validate with LocalPosition before querying a database.
// An empty string returns an empty Cursor and nil error.
func DecodeCursor(s string) (Cursor, error) {
	if strings.HasPrefix(s, "s1.") {
		_, local, err := PositionSource(s)
		if err != nil {
			return nil, err
		}
		s = local
	}
	if s == "" {
		return Cursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("urdr: invalid cursor: %w", err)
	}
	if len(raw) == 0 || raw[0] != 1 {
		return nil, errors.New("urdr: invalid cursor version")
	}
	raw = raw[1:]
	c := Cursor{}
	for len(raw) > 0 {
		sh, n := binary.Uvarint(raw)
		if n <= 0 || sh > 32767 {
			return nil, errors.New("urdr: invalid cursor shard")
		}
		raw = raw[n:]
		seq, n := binary.Uvarint(raw)
		if n <= 0 || seq == 0 {
			return nil, errors.New("urdr: invalid cursor seq")
		}
		raw = raw[n:]
		c[int16(sh)] = seq
	}
	return c, nil
}
