// Package idempotency derives the keys urdr gives an event's side effects.
package idempotency

import (
	"encoding/binary"

	"github.com/google/uuid"
)

// namespace makes urdr's keys differ from other name-based UUIDs.
var namespace = uuid.MustParse("cbece1ff-5082-4653-bfd5-c28b0cad1c17")

// Key returns the key of an effect of the event that the command run
// appended at the version of the stream: a name-based UUID (version 5)
// of all of them, so that it fits what external services accept as an
// idempotency key.
func Key(runID, streamType, streamID string, version uint64, effect string) string {
	var b []byte
	for _, s := range []string{runID, streamType, streamID, effect} {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	b = binary.BigEndian.AppendUint64(b, version)
	return uuid.NewSHA1(namespace, b).String()
}
