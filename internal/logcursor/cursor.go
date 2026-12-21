// Package logcursor encodes the embedded engine's shard checkpoints.
package logcursor

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
)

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

// Decode decodes an opaque subscription cursor produced by Cursor.Encode.
// An empty string returns an empty Cursor and nil error.
func Decode(s string) (Cursor, error) {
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
