package store

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"strings"

	"github.com/mashiro/urdr/internal/scoped"
)

// Position is the immutable ID of an event: the database it belongs to, the
// epoch in which it was committed, and its place in the log. A restored backup
// keeps the positions of its events. The events after the restore have another
// epoch, so they never take the ID of an event that the restore removed.
//
// The events of one shard are in the order of their keys, compared byte by
// byte. Events of different shards have no order. A storage chooses its keys
// freely within MaxKey: they can have gaps and different lengths, and only the
// storage that issued a key knows what its bytes mean. It refuses a key that it
// could not have issued when a request uses it.
type Position struct {
	// Source is the durable identity of the database, of up to MaxSource bytes.
	Source string
	// Epoch names the history of the database at the commit, in up to MaxEpoch
	// bytes. It has no order.
	Epoch string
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
	// MaxEpoch is the largest number of bytes in the name of an epoch.
	MaxEpoch = epochLength
	// MaxKey is the largest number of bytes in the key of a position. With
	// MaxSource it keeps the text of a position near a thousand characters.
	// That text becomes part of other keys, whose length a database limits: a
	// receipt is one position, and the state key of a step has one between the
	// names of the reactor and the step.
	MaxKey = 255
)

const positionFormat = "p2"

var errPosition = errors.New("urdr: invalid position")

// maxPositionText is the length of the longest text of a position.
var maxPositionText = len(Position{Source: strings.Repeat("s", MaxSource), Epoch: strings.Repeat("e", MaxEpoch), Shard: MaxShards - 1, Key: strings.Repeat("k", MaxKey)}.String())

// String encodes p as opaque text, or as "" without a key.
func (p Position) String() string {
	if p.Key == "" {
		return ""
	}
	body := append(binary.AppendUvarint(nil, uint64(len(p.Epoch))), p.Epoch...)
	body = append(binary.AppendUvarint(body, uint64(p.Shard)), p.Key...)
	return scoped.Encode(positionFormat, p.Source, body)
}

// ParsePosition reads the text of a position and refuses a damaged one. Text
// without a position is the zero Position. The caller must compare the source
// and the epoch with those of its database.
func ParsePosition(value string) (Position, error) {
	if value == "" {
		return Position{}, nil
	}
	if len(value) > maxPositionText {
		return Position{}, errPosition
	}
	source, body, ok := scoped.Decode(positionFormat, value)
	size, n := binary.Uvarint(body)
	if !ok || len(source) > MaxSource || n <= 0 || size == 0 || size > uint64(min(len(body)-n, MaxEpoch)) {
		return Position{}, errPosition
	}
	epoch, body := string(body[n:n+int(size)]), body[n+int(size):]
	shard, n := binary.Uvarint(body)
	if n <= 0 || shard >= MaxShards || len(body)-n > MaxKey {
		return Position{}, errPosition
	}
	p := Position{Source: source, Epoch: epoch, Shard: int(shard), Key: string(body[n:])}
	// There is one text for each position.
	if p.String() != value {
		return Position{}, errPosition
	}
	return p, nil
}

// epochLength gives an epoch 65 random bits. Two restores of one backup, on
// machines that know nothing of each other, then still get different epochs.
const epochLength = 13

// NewEpoch returns the name of a new epoch. Its value has no order.
func NewEpoch() string { return rand.Text()[:epochLength] }

// ValidEpoch reports whether NewEpoch could have returned the name. It refuses
// a counter or a date, which a second restore could use again.
func ValidEpoch(epoch string) bool {
	return len(epoch) == epochLength && strings.Trim(epoch, "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567") == ""
}
