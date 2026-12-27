// Package store defines storage values shared by Cell implementations.
package store

import (
	"errors"
	"time"
	"unicode/utf8"
)

// RecordTimeout bounds persistence of a completed step.
const RecordTimeout = 5 * time.Second

// Failure is a group failing on an event on a shard.
type Failure struct {
	Name      string
	Error     string
	Stopped   bool
	Since     time.Time
	UpdatedAt time.Time
}

// Kind identifies what a RegistryEntry describes.
type Kind string

const (
	KindStreamType Kind = "stream"
	KindUnion      Kind = "union"
	KindReactor    Kind = "reactor"
	KindCommand    Kind = "command"
	// KindHandlers is what the handlers of a group take, recorded by the
	// processes that run it.
	KindHandlers Kind = "handlers"
)

// RegistryEntry describes one registered component for the admin console.
type RegistryEntry struct {
	Kind        Kind
	Name        string
	Digest      string
	Data        []byte
	Version     string
	FirstSeenAt time.Time
	LastSeenAt  time.Time
}

// MaxStepName is the maximum length of a reaction step name.
const MaxStepName = 500

// Step is a recorded reaction step result.
type Step struct {
	Reactor string
	Name    string
	Type    string
	Data    []byte
}

// StreamFilter selects streams of Type in UTF-8 byte order.
type StreamFilter struct {
	Type   string
	Prefix string
	After  string
	Limit  int
}

// Bounds returns the UTF-8 byte-order range for f.
func (f StreamFilter) Bounds() (from string, inclusive bool, to string) {
	from, inclusive = f.Prefix, true
	if f.After != "" && f.After >= f.Prefix {
		from, inclusive = f.After, false
	}
	return from, inclusive, successor(f.Prefix)
}

func successor(prefix string) string {
	rs := []rune(prefix)
	for i := len(rs) - 1; i >= 0; i-- {
		switch rs[i] {
		case utf8.MaxRune:
			continue
		case 0xD7FF:
			rs[i] = 0xE000
		default:
			rs[i]++
		}
		return string(rs[:i+1])
	}
	return ""
}

// Origin records what caused a command.
type Origin struct {
	CausedBy      string
	CorrelationID string
	Actor         string
}

// Metadata records where an event came from.
type Metadata struct {
	Command string
	RunID   string
	Origin
}

// Activity summarizes recent events stored in the cluster.
type Activity struct {
	// TotalEvents is the sum of all shard sequence counters.
	TotalEvents uint64
	Counts      []ActivityCount
	Partial     bool
}

// ActivityCount counts events of one stream type and case in one time bucket.
type ActivityCount struct {
	Bucket     int
	StreamType string
	Event      string
	Count      int
}

// Snapshot is an encoded stream state at Version.
type Snapshot struct {
	Version uint64
	Data    []byte
}

// Range selects a stream's events by version.
type Range struct {
	After, Before uint64
	Limit         int
	Newest        bool
	DataOnly      bool
}

// StreamRef names a stream.
type StreamRef struct {
	Type string
	ID   string
}

// String returns "<type>-<id>".
func (s StreamRef) String() string { return s.Type + "-" + s.ID }

// Record is a stored event in the sharded log.
type Record struct {
	// Position is the encoded Position of the event. It and Source are
	// populated when a record crosses a database boundary.
	Position string
	Source   string
	Stream   StreamRef
	Version  uint64
	Shard    int
	// RecordedAt is the time of the event, by the clock of the process that
	// appended it.
	RecordedAt time.Time
	// StoredAt is optional storage time.
	StoredAt     time.Time
	Data         []byte
	Case         string
	TraceContext string
	Metadata     Metadata
	// Decoded optionally carries the already-decoded event message in memory
	// (e.g. from Append to the state cache) so callers
	// avoid redundant protobuf unmarshaling.
	Decoded any
}

// NewEvent is an event to append.
type NewEvent struct {
	Case string
	// Number is the field number of Case in the event union.
	Number  int32
	Data    []byte
	Decoded any
}

// SnapshotWrite is a snapshot an append stores with its events.
type SnapshotWrite struct {
	Stream       StreamRef
	StateVersion string
	Snapshot     Snapshot
}

var ErrUnknownPosition = errors.New("urdr: no event has the key")
