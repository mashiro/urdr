// Package store defines storage values shared by Cell implementations.
package store

import (
	"errors"
	"iter"
	"strings"
	"time"
	"unicode/utf8"
)

// RecordTimeout bounds persistence of a completed step.
const RecordTimeout = 5 * time.Second

// Failure is a reactor failing on an event on a shard.
type Failure struct {
	Name      string
	Key       EventKey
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
	// KindHandlers is what the handlers of a reactor take, recorded by the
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

// RequestKind is the operator action a Request represents.
type RequestKind string

const (
	RequestRebuild    RequestKind = "rebuild"
	RequestRetry      RequestKind = "retry"
	RequestResume     RequestKind = "resume"
	RequestSkipFailed RequestKind = "skip_failed"
	RequestPause      RequestKind = "pause"
	RequestUnschedule RequestKind = "unschedule"
	// RequestHandlerVersion moves a reactor to another handler version.
	RequestHandlerVersion RequestKind = "handler_version"
)

// RequestState is the lifecycle state of a Request.
type RequestState int

const (
	RequestPending RequestState = iota
	RequestRunning
	RequestSucceeded
	RequestFailed
	RequestCanceled
	RequestExpired
)

const (
	RequestClaim  = time.Minute
	RequestExpiry = 24 * time.Hour
	RequestClaims = 3
)

// Request is an operator request recorded in the database.
type Request struct {
	ID          uint64
	Kind        RequestKind
	Name        string
	Key         EventKey
	Actor       string
	State       RequestState
	Error       string
	RequestedAt time.Time
	FinishedAt  time.Time
	// HandlerVersion is the version a RequestHandlerVersion selected.
	HandlerVersion uint64 `json:",omitempty"`
}

// RequestFilter selects operator requests.
type RequestFilter struct {
	ID     uint64
	Name   string
	Before uint64
	Limit  int
	Open   bool
}

// MaxStepName is the maximum length of a reaction step name.
const MaxStepName = 500

// Step is a recorded reaction step result.
type Step struct {
	Reactor string
	Key     EventKey
	Name    string
	Type    string
	Data    []byte
}

// Scheduled is a command scheduled to run when due.
type Scheduled struct {
	Key          string
	Timer        string
	Command      string
	Data         []byte
	Due          time.Time
	TraceContext string
	Origin       Origin
	Next         time.Time
	Attempts     int
	Claim        time.Time
}

// TimerName builds a reactor timer name.
func TimerName(reactor, command, id string) string {
	return TimerPrefix(reactor) + command + "/" + id
}

// TimerPrefix builds the prefix for all timers belonging to reactor.
func TimerPrefix(reactor string) string {
	return timerEscaper.Replace(reactor) + "/"
}

// ParseTimer parses a name produced by TimerName.
func ParseTimer(name string) (reactor, command, id string, ok bool) {
	escaped, rest, ok1 := strings.Cut(name, "/")
	command, id, ok2 := strings.Cut(rest, "/")
	if !ok1 || !ok2 {
		return "", "", "", false
	}
	reactor = strings.NewReplacer("%2F", "/", "%25", "%").Replace(escaped)
	return reactor, command, id, true
}

var timerEscaper = strings.NewReplacer("%", "%25", "/", "%2F")

// TimerChange schedules or cancels a reactor timer ordered by the event
// that triggered it. Changes on one shard follow event positions.
// Across shards, Cells use the appending process's recorded time, so
// clock skew can change which update wins.
type TimerChange struct {
	Timer    string
	Key      EventKey
	StoredAt time.Time
	Schedule *Scheduled
}

// ScheduleFilter selects scheduled commands.
type ScheduleFilter struct {
	Command string
	Reactor string
	After   Scheduled
	Limit   int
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

// StreamInfo summarizes a stream that has events.
type StreamInfo struct {
	Stream    StreamRef
	Version   uint64
	UpdatedAt time.Time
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

// Progress reports aggregate follower lag across all shards.
type Progress struct {
	// TotalEvents is the sum of events passed across all shards.
	TotalEvents uint64
	// Behind counts events not yet passed across all shards.
	Behind uint64
	// Oldest is the RecordedAt of the oldest unread event across all shards,
	// or zero when caught up.
	Oldest time.Time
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

// Skipped is an event a follower gave up on.
type Skipped struct {
	Key        EventKey
	Error      string
	RecordedAt time.Time
}

// Snapshot is an encoded stream state at Version.
type Snapshot struct {
	Version uint64
	Data    []byte
}

// Collect gathers records from an iterator into a slice.
func Collect(records iter.Seq2[Record, error]) ([]Record, error) {
	var rs []Record
	for r, err := range records {
		if err != nil {
			return nil, err
		}
		rs = append(rs, r)
	}
	return rs, nil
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
	// RemotePosition carries an opaque remote delivery identity when there is no numeric sequence.
	RemotePosition string
	// Source is populated when a record crosses a database boundary.
	Source  string
	Stream  StreamRef
	Version uint64
	Shard   int16
	Seq     uint64
	// RecordedAt is the time of the event, by the clock of the process that
	// appended it.
	RecordedAt time.Time
	// StoredAt is optional storage time. Cell events carry RecordedAt,
	// which supplies the cross-shard timer ordering time.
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

// Key returns the event's EventKey.
func (r Record) Key() EventKey { return EventKey{Shard: r.Shard, Seq: r.Seq} }

// Position returns the opaque identity of the event in its source database.
func (r Record) Position() string {
	if r.RemotePosition != "" {
		return r.RemotePosition
	}
	if r.Source == "" {
		return ""
	}
	return ScopePosition(r.Source, r.Key().String())
}

// NewEvent is an event to append.
type NewEvent struct {
	Case    string
	Data    []byte
	Decoded any
}

// Append is what a command appends atomically.
type Append struct {
	Writes  []Write
	Uniques []UniqueOp
	// Snapshots are stored with the events, each unless a newer version is
	// already stored for its StateVersion, or
	// not at all.
	Snapshots    []SnapshotWrite
	Outcome      *Outcome
	Retention    time.Duration
	TraceContext string
	Metadata     Metadata
}

// SnapshotWrite is a snapshot an append stores with its events.
type SnapshotWrite struct {
	Stream       StreamRef
	StateVersion string
	Snapshot     Snapshot
}

// Write is what a command appends to one stream.
type Write struct {
	Stream   StreamRef
	Expected uint64
	Events   []NewEvent
}

// StreamVersion pairs a stream with its version.
type StreamVersion struct {
	Stream  StreamRef
	Version uint64
}

// Outcome is what a command with a command id decided.
type Outcome struct {
	// RequestHash binds an idempotency key to an immutable command payload.
	RequestHash []byte
	Key         string
	Streams     []StreamVersion
	Command     string
	Token       string
	Rejection   []byte
}

var (
	ErrVersionConflict = errors.New("urdr: the stream has moved on")
	// ErrUnconfirmed is what an inline callback returns when it was called
	// before its append is confirmed and needs the records' sequences: it is
	// then called again, once the append is confirmed.
	ErrUnconfirmed      = errors.New("urdr: the append is not confirmed yet")
	ErrDuplicateCommand = errors.New("urdr: the command's key is already recorded")
	ErrUnknownPosition  = errors.New("urdr: no event has the key")
	ErrDeleted          = errors.New("urdr: the stream was deleted")
	ErrBehind           = errors.New("urdr: a reactor has not passed the stream's events")
	ErrNotSkipped       = errors.New("urdr: the event was not skipped")
	ErrPaused           = errors.New("urdr: the reactor is already paused")
	ErrNotPaused        = errors.New("urdr: the reactor is not paused")
	ErrNotFailing       = errors.New("urdr: it does not fail on the event")
	ErrNotPending       = errors.New("urdr: the request is not pending")
	ErrNotScheduled     = errors.New("urdr: no command is scheduled with the key")
	// ErrScheduled is a schedule under a key that holds a different one.
	ErrScheduled = errors.New("urdr: another command or time is scheduled with the key")
)

// DuplicateCommandError is ErrDuplicateCommand together with the outcome
// recorded under the command's key, from a store that read it while it
// refused the command: the caller needs no call to Outcome.
type DuplicateCommandError struct{ Outcome Outcome }

func (*DuplicateCommandError) Error() string { return ErrDuplicateCommand.Error() }

// Is reports that the error is ErrDuplicateCommand.
func (*DuplicateCommandError) Is(target error) bool { return target == ErrDuplicateCommand }

// Worker is a live follower process and the groups it temporarily cannot serve.
type Worker struct {
	ID       string
	Disabled []int
}

// FollowerPosition is a shard head and committed follower sequence from one snapshot.
type FollowerPosition struct {
	Shard     int16
	Head, Seq uint64
	// Paused tells that the follower was paused in the snapshot, on every
	// shard: a reactor that is does not react from the position.
	Paused bool
}
