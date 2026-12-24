package store

import (
	"encoding/binary"
	"errors"
	"strings"

	"github.com/mashiro/urdr/internal/scoped"
)

// Position is the place of an event in a log, and so the event's identity.
//
// The events of one shard are in the order of their keys, compared byte by
// byte. Events of different shards have no order. A storage chooses its keys
// freely within MaxKey: they can have gaps and different lengths, and only the
// storage that issued a key knows what its bytes mean. It refuses a key that it
// could not have issued when a request uses it.
type Position struct {
	// Source is the durable identity of the database, of up to MaxSource bytes.
	Source string
	// Shard counts from 0 and is below MaxShards.
	Shard int
	// Key is empty only in the zero Position, which stands for no event.
	Key string
}

// The limits hold for every storage. A storage can have lower ones, which only
// its adapter knows.
const (
	// MaxShards is the largest number of shards of a log. Every worker visits
	// each shard for its timers a few times a second, an operator's list reads
	// one shard after another, and a cursor can hold a position for each shard.
	// The ID of an operator request also has room for no more.
	MaxShards = 1024
	// MaxSource is the largest number of bytes in the identity of a database,
	// as in other names.
	MaxSource = 512
	// MaxKey is the largest number of bytes in the key of a position. With
	// MaxSource it keeps the text of a position near a thousand characters.
	// That text becomes part of other keys, whose length a database limits: a
	// receipt is one position, and the state key of a step has one between the
	// names of the reactor and the step.
	MaxKey = 255
)

const positionFormat = "p1"

var errPosition = errors.New("urdr: invalid position")

// maxPositionText is the length of the longest text of a position.
var maxPositionText = len(Position{Source: strings.Repeat("s", MaxSource), Shard: MaxShards - 1, Key: strings.Repeat("k", MaxKey)}.String())

// String encodes p as opaque text, or as "" without a key.
func (p Position) String() string {
	if p.Key == "" {
		return ""
	}
	return scoped.Encode(positionFormat, p.Source, append(binary.AppendUvarint(nil, uint64(p.Shard)), p.Key...))
}

// ParsePosition reads the text of a position and refuses a damaged one. Text
// without a position is the zero Position. The caller must compare the source
// with the one of its database.
func ParsePosition(value string) (Position, error) {
	if value == "" {
		return Position{}, nil
	}
	if len(value) > maxPositionText {
		return Position{}, errPosition
	}
	source, body, ok := scoped.Decode(positionFormat, value)
	shard, n := binary.Uvarint(body)
	p := Position{Source: source, Shard: int(shard)}
	if ok && len(source) <= MaxSource && n > 0 && shard < MaxShards && len(body)-n <= MaxKey {
		p.Key = string(body[n:])
	}
	// There is one text for each position.
	if p.String() != value {
		return Position{}, errPosition
	}
	return p, nil
}
