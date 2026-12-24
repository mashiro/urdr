package postgres

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// eventKey is where an event is in the log.
type eventKey struct {
	shard int16
	seq   uint64
}

// event is a stored event with its sequence in its shard and the epoch of its
// commit.
type event struct {
	store.Record
	Seq   uint64
	Epoch string
}

// logKey is the key of a sequence in a position. Keys on a shard have the order
// of the events. A shard without events ends at sequence 0, which has no key.
func logKey(seq uint64) string {
	if seq == 0 {
		return ""
	}
	return string(binary.BigEndian.AppendUint64(nil, seq))
}

// sequence reads a logKey. It refuses a key that this storage cannot have
// issued.
func sequence(key string) (uint64, error) {
	if key == "" {
		return 0, nil
	}
	if len(key) == 8 {
		if seq := binary.BigEndian.Uint64([]byte(key)); seq > 0 && seq <= math.MaxInt64 {
			return seq, nil
		}
	}
	return 0, invalidCellRequest()
}

// position is the public position of an event that was committed in an epoch.
func (c *cell) position(shard int16, epoch string, seq uint64) string {
	return store.Position{Source: c.source, Epoch: epoch, Shard: int(shard), Key: logKey(seq)}.String()
}

// at is the public position of a sequence whose row was not read. The history
// tells the epoch.
func (c *cell) at(shard int16, seq uint64) string { return c.At(int(shard), logKey(seq)) }

// eventKey returns where a position of this log is.
func (b *binding) eventKey(position string) (eventKey, error) {
	at, err := b.Place(position)
	if err != nil {
		return eventKey{}, err
	}
	seq, err := sequence(at.Key)
	return eventKey{shard: int16(at.Shard), seq: seq}, err
}

// stepEvent returns where the event of a step is. A state key can look like a
// step without a position of this log, also one of an event that a restore
// removed. It belongs to no event then.
func (s *database) stepEvent(key string) (eventKey, bool) {
	b := s.bound.Load()
	if b == nil {
		return eventKey{}, false
	}
	event, err := b.eventKey(cellstate.StepPosition(key))
	return event, err == nil
}

// pastEpoch is how the database stores an epoch that a restore ended: the last
// sequence that each shard kept.
type pastEpoch struct {
	ID   string   `json:"id"`
	Ends []uint64 `json:"ends"`
}

func writeEpochs(past logposition.History) (string, error) {
	stored := make([]pastEpoch, len(past))
	for i, e := range past {
		stored[i] = pastEpoch{ID: e.ID, Ends: make([]uint64, len(e.Ends))}
		for j, end := range e.Ends {
			seq, err := sequence(end)
			if err != nil {
				return "", err
			}
			stored[i].Ends[j] = seq
		}
	}
	b, err := json.Marshal(stored)
	return string(b), err
}

func readEpochs(value string) (logposition.History, error) {
	var stored []pastEpoch
	if err := json.Unmarshal([]byte(value), &stored); err != nil {
		return nil, fmt.Errorf("postgres: invalid epoch history: %w", err)
	}
	var past logposition.History
	for _, e := range stored {
		ends := make([]string, len(e.Ends))
		for j, seq := range e.Ends {
			if seq > math.MaxInt64 {
				return nil, fmt.Errorf("postgres: invalid epoch history: sequence %d", seq)
			}
			ends[j] = logKey(seq)
		}
		past = append(past, logposition.Epoch{ID: e.ID, Ends: ends})
	}
	return past, nil
}

// refuse returns the error for a token or a position that err refused.
func (c *cell) refuse(ctx context.Context, err error) error {
	return cellatomic.Refusal(ctx, err, c.inEpoch)
}

// checkResume refuses positions that this log cannot have issued.
func (c *cell) checkResume(ctx context.Context, positions []string) error {
	for _, p := range positions {
		if _, err := c.eventKey(p); err != nil {
			return c.refuse(ctx, err)
		}
	}
	return nil
}

// shard returns the shard of a stream as the tables store it.
func (s *database) shard(ref store.StreamRef) int16 { return int16(store.Shard(ref, s.shards)) }
