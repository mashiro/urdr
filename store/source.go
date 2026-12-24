package store

import (
	"encoding/binary"
	"errors"
	"math"

	"github.com/mashiro/urdr/internal/scoped"
)

// Position is the place of an event in a log, and so the event's identity.
//
// The events of one shard are in the order of their keys, compared byte by
// byte. Events of different shards have no order. A storage chooses its keys
// freely: they can have gaps and different lengths, and only the storage that
// issued a key knows what its bytes mean. It refuses a key that it could not
// have issued when a request uses it.
type Position struct {
	// Source is the durable identity of the database.
	Source string
	// Shard counts from 0.
	Shard int
	// Key is empty only in the zero Position, which stands for no event.
	Key string
}

const positionFormat = "p1"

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
	source, body, ok := scoped.Decode(positionFormat, value)
	shard, n := binary.Uvarint(body)
	p := Position{Source: source, Shard: int(shard)}
	if ok && n > 0 && shard <= math.MaxInt32 {
		p.Key = string(body[n:])
	}
	// There is one text for each position.
	if p.String() != value {
		return Position{}, errors.New("urdr: invalid position")
	}
	return p, nil
}
