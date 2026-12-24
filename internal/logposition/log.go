// Package logposition interprets the scoped event positions of one cell.
package logposition

import (
	"cmp"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// History is the epochs of a log in the order in which it had them. The last
// one is current. Each restore ends an epoch and starts the next one.
type History []Epoch

// Epoch is a part of the log between two restores.
type Epoch struct {
	ID string
	// Ends holds the local position of the last event of each shard that the
	// restore after this epoch kept, or "" for a shard without events. The
	// current epoch has none.
	Ends []string
}

// Started is the history of a log that was never restored.
func Started(epoch string) History { return History{{ID: epoch}} }

// Restored returns the history after a restore that kept the events up to ends.
func (h History) Restored(epoch string, ends []string) History {
	out := append(History(nil), h...)
	out[len(out)-1].Ends = ends
	return append(out, Epoch{ID: epoch})
}

// Current returns the epoch of new events.
func (h History) Current() string { return h[len(h)-1].ID }

// Has reports whether the log had the epoch.
func (h History) Has(epoch string) bool {
	for _, e := range h {
		if e.ID == epoch {
			return true
		}
	}
	return false
}

// Log describes an immutable position namespace.
type Log struct {
	source  string
	shards  int
	format  v.PositionFormat
	history History
}

// Sequence describes a log with contiguous per-shard event numbers.
func Sequence(source string, shards int, history History) Log {
	return Log{source, shards, v.PositionFormat_POSITION_FORMAT_SEQUENCE, history}
}

// Versionstamp describes a log ordered by transaction stamp and event index.
func Versionstamp(source string, shards int, history History) Log {
	return Log{source, shards, v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP, history}
}

// Parse validates a remote description without retaining caller-owned data.
func Parse(info *v.PositionInfo) (Log, error) {
	invalid := connect.NewError(connect.CodeDataLoss, "invalid cell position configuration")
	limit := map[v.PositionFormat]int{
		v.PositionFormat_POSITION_FORMAT_SEQUENCE:     1 << 15,
		v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP: 256,
	}[info.GetFormat()]
	l := Log{source: info.GetSource(), shards: int(info.GetShards()), format: info.GetFormat()}
	if l.source == "" || l.shards < 1 || l.shards > limit || info.GetEpoch() == "" {
		return Log{}, invalid
	}
	for _, past := range info.GetPastEpochs() {
		if past.GetEpoch() == "" || len(past.GetEnds()) != l.shards {
			return Log{}, invalid
		}
		ends := make([]string, l.shards)
		for j, end := range past.GetEnds() {
			ends[j] = string(end)
		}
		l.history = append(l.history, Epoch{ID: past.GetEpoch(), Ends: ends})
	}
	l.history = append(l.history, Epoch{ID: info.GetEpoch()})
	if err := l.Validate(); err != nil {
		return Log{}, invalid
	}
	return l, nil
}

// Validate reports a history that cannot place every position: a repeated
// epoch, or an epoch that ends before the one that precedes it.
func (l Log) Validate() error {
	invalid := connect.NewError(connect.CodeDataLoss, "invalid epoch history")
	seen := map[string]bool{}
	before := make([]place, l.shards)
	for i, e := range l.history {
		if e.ID == "" || seen[e.ID] || (e.Ends == nil) != (i == len(l.history)-1) || e.Ends != nil && len(e.Ends) != l.shards {
			return invalid
		}
		seen[e.ID] = true
		for j, end := range e.Ends {
			var at place
			if end != "" {
				var ok bool
				if at, ok = l.place(end); !ok || at.shard != j {
					return invalid
				}
			}
			if at.compare(before[j]) < 0 {
				return invalid
			}
			before[j] = at
		}
	}
	if len(l.history) == 0 {
		return invalid
	}
	return nil
}

// PositionInfo returns a detached description for HTTP clients.
func (l Log) PositionInfo() *v.PositionInfo {
	b := v.PositionInfo_builder{Source: l.source, Shards: uint32(l.shards), Format: l.format, Epoch: l.Epoch()}
	for _, e := range l.history[:len(l.history)-1] {
		past := v.PastEpoch_builder{Epoch: e.ID}
		for _, end := range e.Ends {
			past.Ends = append(past.Ends, []byte(end))
		}
		b.PastEpochs = append(b.PastEpochs, past.Build())
	}
	return b.Build()
}

// Shards returns the number of log shards.
func (l Log) Shards() int { return l.shards }

// Epoch returns the epoch of new events. It changes with every restore.
func (l Log) Epoch() string { return l.history.Current() }

// Restored reports whether the log ever went back to a backup. No name of a
// subscriber is new to such a log, because the restore can have removed it.
func (l Log) Restored() bool { return len(l.history) > 1 }

// History returns the epochs of the log.
func (l Log) History() History { return l.history }

// place is a local position. The zero place is before every event.
type place struct {
	shard int
	seq   uint64
	stamp string
}

func (p place) compare(q place) int {
	return cmp.Or(cmp.Compare(p.seq, q.seq), strings.Compare(p.stamp, q.stamp))
}

func (l Log) place(local string) (place, bool) {
	if l.format == v.PositionFormat_POSITION_FORMAT_VERSIONSTAMP {
		if len(local) != 15 || !strings.HasPrefix(local, "v1") || int(local[2]) >= l.shards {
			return place{}, false
		}
		return place{shard: int(local[2]), stamp: local[3:]}, true
	}
	key, err := store.ParseEventKey(local)
	if err != nil || key.IsZero() || int(key.Shard) >= l.shards || key.String() != local {
		return place{}, false
	}
	return place{shard: int(key.Shard), seq: key.Seq}, true
}

// epochAt returns the epoch that has the place, from the end of the epoch
// before it to its own end.
func (l Log) epochAt(p place) string {
	for _, e := range l.history[:len(l.history)-1] {
		if end := e.Ends[p.shard]; end != "" {
			if last, ok := l.place(end); ok && p.compare(last) <= 0 {
				return e.ID
			}
		}
	}
	return l.Epoch()
}

// EndsAfter reports whether a past epoch of the shard ended after the local
// position, or after an empty shard for "". A new event could then take an old
// place.
func (l Log) EndsAfter(shard int, local string) bool {
	past := l.history[:len(l.history)-1]
	if len(past) == 0 || shard < 0 || shard >= l.shards {
		return false
	}
	end, ended := l.place(past[len(past)-1].Ends[shard])
	last, _ := l.place(local)
	return ended && end.compare(last) > 0
}

// At returns the position with the given local part. Its epoch follows from
// the ends of the past epochs.
func (l Log) At(local string) string {
	p, ok := l.place(local)
	if !ok {
		return ""
	}
	return store.Position{Source: l.source, Epoch: l.epochAt(p), Local: local}.String()
}

// EpochAt returns the epoch that has the local position.
func (l Log) EpochAt(local string) (string, bool) {
	p, ok := l.place(local)
	if !ok {
		return "", false
	}
	return l.epochAt(p), true
}

// decode refuses a position of an event that a restore removed: its epoch does
// not reach its place.
func (l Log) decode(value string) (place, bool) {
	pos, err := store.ParsePosition(value)
	if err != nil || pos.Source != l.source {
		return place{}, false
	}
	p, ok := l.place(pos.Local)
	return p, ok && l.epochAt(p) == pos.Epoch
}

// Local returns the local part of a position in this log.
func (l Log) Local(value string) (string, bool) {
	if _, ok := l.decode(value); !ok {
		return "", false
	}
	pos, err := store.ParsePosition(value)
	return pos.Local, err == nil
}

// ShardOf returns the shard of a position in this log.
func (l Log) ShardOf(value string) (int, error) {
	p, ok := l.decode(value)
	if !ok {
		return 0, connect.NewError(connect.CodeInvalidArgument, "invalid position for cell")
	}
	return p.shard, nil
}

// ComparePositions orders positions only within a single shard. The epochs do
// not decide the order: a later epoch starts after the end of the earlier one.
func (l Log) ComparePositions(a, b string) (int, bool) {
	p, ok := l.decode(a)
	if !ok {
		return 0, false
	}
	q, ok := l.decode(b)
	if !ok || p.shard != q.shard {
		return 0, false
	}
	return p.compare(q), true
}
