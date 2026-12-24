package store

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"strings"
)

// Position is the immutable ID of an event: the database it belongs to, the
// epoch in which it was committed, and its place in the log. A restored backup
// keeps the positions of its events. The events after the restore have another
// epoch, so they never take the ID of an event that the restore removed.
type Position struct {
	Source string
	Epoch  string
	// Local is the shard and the place in it, in the format of the storage.
	Local string
}

const positionFormat = "e1."

var positionBase64 = base64.RawURLEncoding.Strict()

// String encodes the position as one opaque value. Without a local position
// it is empty, which stands for no event.
func (p Position) String() string {
	if p.Local == "" {
		return ""
	}
	return positionFormat + positionBase64.EncodeToString([]byte(p.Source)) + "." +
		positionBase64.EncodeToString([]byte(p.Epoch)) + "." + positionBase64.EncodeToString([]byte(p.Local))
}

// ParsePosition decodes an event position or a cursor. An empty value is the
// zero Position. The caller must compare the source and the epoch with those of
// its database before it uses the local position.
func ParsePosition(value string) (Position, error) {
	if value == "" {
		return Position{}, nil
	}
	parts := strings.Split(value, ".")
	if len(parts) != 4 || parts[0]+"." != positionFormat {
		return Position{}, errors.New("urdr: position has no source and epoch")
	}
	var decoded [3]string
	for i, part := range parts[1:] {
		raw, err := positionBase64.DecodeString(part)
		if err != nil || len(raw) == 0 {
			return Position{}, errors.New("urdr: invalid position")
		}
		decoded[i] = string(raw)
	}
	p := Position{Source: decoded[0], Epoch: decoded[1], Local: decoded[2]}
	if p.String() != value {
		return Position{}, errors.New("urdr: invalid position")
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
