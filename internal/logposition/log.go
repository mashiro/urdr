// Package logposition interprets the scoped event positions of one cell. It
// knows the epochs and the shards of the log and the order of the keys, but not
// what a key means to the storage.
package logposition

import (
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// History is the epochs of a log in the order in which it had them. The last
// one is current. Each restore ends an epoch and starts the next one.
type History []Epoch

// Epoch is a part of the log between two restores.
type Epoch struct {
	ID string
	// Ends holds the key of the last event of each shard that the restore after
	// this epoch kept, or "" for a shard without events. The current epoch has
	// none.
	Ends []string
}

// Started is the history of a log that was never restored.
func Started(epoch string) History { return History{{ID: epoch}} }

// Restored returns the history after a restore that kept the events up to ends.
func (h History) Restored(epoch string, ends []string) History {
	out := slices.Clone(h)
	out[len(out)-1].Ends = ends
	return append(out, Epoch{ID: epoch})
}

// Current returns the epoch of new events.
func (h History) Current() string { return h[len(h)-1].ID }

// Has reports whether the log had the epoch.
func (h History) Has(epoch string) bool {
	return slices.ContainsFunc(h, func(e Epoch) bool { return e.ID == epoch })
}

// Log describes an immutable position namespace.
type Log struct {
	source  string
	shards  int
	history History
}

// New describes the log of a database. Every storage has the same contract for
// its positions and the same limits, see store.Position. A storage that reads
// the history from its data calls Validate before it uses the log.
func New(source string, shards int, history History) Log { return Log{source, shards, history} }

// Parse validates a remote description. A server that claims more shards than a
// log can have is refused before anything visits or allocates them.
func Parse(info *v.PositionInfo) (Log, error) {
	invalid := connect.NewError(connect.CodeDataLoss, "invalid cell position configuration")
	src, n := info.GetSource(), info.GetShards()
	if src == "" || len(src) > store.MaxSource || n < 1 || n > store.MaxShards {
		return Log{}, invalid
	}
	l := Log{source: src, shards: int(n)}
	for _, past := range info.GetPastEpochs() {
		ends := make([]string, len(past.GetEnds()))
		for j, end := range past.GetEnds() {
			ends[j] = string(end)
		}
		l.history = append(l.history, Epoch{ID: past.GetEpoch(), Ends: ends})
	}
	l.history = append(l.history, Epoch{ID: info.GetEpoch()})
	if l.Validate() != nil {
		return Log{}, invalid
	}
	return l, nil
}

// Validate reports a history that cannot place every position: a repeated
// epoch, or an epoch that ends before the one that precedes it. The limits of a
// position hold for its epochs and ends too.
func (l Log) Validate() error {
	invalid := connect.NewError(connect.CodeDataLoss, "invalid epoch history")
	if len(l.history) == 0 {
		return invalid
	}
	seen := map[string]bool{}
	var before []string
	for i, e := range l.history {
		if e.ID == "" || len(e.ID) > store.MaxEpoch || seen[e.ID] {
			return invalid
		}
		seen[e.ID] = true
		if i == len(l.history)-1 {
			if e.Ends != nil {
				return invalid
			}
			break
		}
		if len(e.Ends) != l.shards {
			return invalid
		}
		for j, end := range e.Ends {
			if len(end) > store.MaxKey || before != nil && end < before[j] {
				return invalid
			}
		}
		before = e.Ends
	}
	return nil
}

// PositionInfo returns a detached description for HTTP clients.
func (l Log) PositionInfo() *v.PositionInfo {
	b := v.PositionInfo_builder{Source: l.source, Shards: uint32(l.shards), Epoch: l.Epoch()}
	for _, e := range l.past() {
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
func (l Log) Restored() bool { return len(l.past()) > 0 }

// History returns the epochs of the log.
func (l Log) History() History { return l.history }

func (l Log) past() History { return l.history[:len(l.history)-1] }

// EpochAt returns the epoch that has a key on a shard: the first one that did
// not end before it. A later epoch starts after the end of the earlier one, so
// the epochs never change the order of the keys.
func (l Log) EpochAt(shard int, key string) string {
	for _, e := range l.past() {
		if key <= e.Ends[shard] {
			return e.ID
		}
	}
	return l.Epoch()
}

// EndsAfter reports whether a past epoch of the shard ended after the key, or
// after an empty shard for "". A new event could then take an old place.
func (l Log) EndsAfter(shard int, key string) bool {
	return l.FormerEnd(shard) > key
}

// FormerEnd returns the key of the last event of a shard that the last restore
// kept, or "" without one. A worker of the lost time can have got every event up
// to there, whatever the backup says about it.
func (l Log) FormerEnd(shard int) string {
	past := l.past()
	if len(past) == 0 {
		return ""
	}
	return past[len(past)-1].Ends[shard]
}

// At returns the position of the event with a key on a shard, or "" without a
// key. Its epoch follows from the ends of the past epochs.
func (l Log) At(shard int, key string) string {
	if key == "" {
		return ""
	}
	return store.Position{Source: l.source, Epoch: l.EpochAt(shard, key), Shard: shard, Key: key}.String()
}

// Place reads a position of this log. It refuses one of an event that a restore
// removed, because the epoch of such an event does not reach its place. In a
// process from before a restore it also refuses new events, so the caller passes
// the error to cellatomic.Refusal. Only the storage can tell whether it issued
// the key.
func (l Log) Place(value string) (store.Position, error) {
	p, err := store.ParsePosition(value)
	if err != nil || p.Key == "" || p.Source != l.source || p.Shard >= l.shards {
		return store.Position{}, connect.NewError(connect.CodeInvalidArgument, "invalid position for cell")
	}
	if p.Epoch != l.EpochAt(p.Shard, p.Key) {
		return store.Position{}, cellatomic.OtherEpoch()
	}
	return p, nil
}

// Lost reports whether a restore removed the event of a position, for a log
// without events in its current epoch. The backup may never have heard of the
// epoch of that event, if it began after the backup.
func (l Log) Lost(value string) (bool, error) {
	p, err := store.ParsePosition(value)
	invalid := connect.NewError(connect.CodeInvalidArgument, "invalid position for cell")
	if err != nil || p.Key == "" || p.Source != l.source || p.Shard >= l.shards || p.Epoch == l.Epoch() {
		return false, invalid
	}
	i := slices.IndexFunc(l.history, func(e Epoch) bool { return e.ID == p.Epoch })
	if i < 0 {
		return true, nil
	}
	if i > 0 && p.Key <= l.history[i-1].Ends[p.Shard] {
		return false, invalid
	}
	return p.Key > l.history[i].Ends[p.Shard], nil
}

// ShardOf returns the shard of a position in this log.
func (l Log) ShardOf(value string) (int, error) {
	p, err := l.Place(value)
	return p.Shard, err
}

// ComparePositions orders positions only within a single shard.
func (l Log) ComparePositions(a, b string) (int, bool) {
	p, err := l.Place(a)
	if err != nil {
		return 0, false
	}
	q, err := l.Place(b)
	if err != nil || p.Shard != q.Shard {
		return 0, false
	}
	return strings.Compare(p.Key, q.Key), true
}
