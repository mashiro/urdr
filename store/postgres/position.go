package postgres

import (
	"encoding/binary"
	"math"

	"github.com/mashiro/urdr/store"
)

// eventKey is where an event is in the log.
type eventKey struct {
	shard int16
	seq   uint64
}

// event is a stored event with its sequence in its shard.
type event struct {
	store.Record
	Seq uint64
}

// position is the public position of an event. The sequence is written so that
// the bytes of two positions on a shard have the order of the events.
func (c *cell) position(shard int16, seq uint64) string {
	key := binary.BigEndian.AppendUint64(nil, seq)
	return store.Position{Source: c.source, Shard: int(shard), Key: string(key)}.String()
}

// eventKey returns where a position of this log is. It refuses a key that
// this storage cannot have issued.
func (c *cell) eventKey(position string) (eventKey, error) {
	at, err := store.ParsePosition(position)
	if err != nil || at.Source != c.source || at.Shard >= c.db.shards || len(at.Key) != 8 {
		return eventKey{}, invalidCellRequest()
	}
	seq := binary.BigEndian.Uint64([]byte(at.Key))
	if seq == 0 || seq > math.MaxInt64 {
		return eventKey{}, invalidCellRequest()
	}
	return eventKey{shard: int16(at.Shard), seq: seq}, nil
}

// checkResume refuses positions that this log cannot have issued.
func (c *cell) checkResume(positions []string) error {
	for _, p := range positions {
		if _, err := c.eventKey(p); err != nil {
			return err
		}
	}
	return nil
}

// shard returns the shard of a stream as the tables store it.
func (s *database) shard(ref store.StreamRef) int16 { return int16(store.Shard(ref, s.shards)) }
