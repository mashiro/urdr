// Package store is the contract between urdr and a distributed database
// adapter whose transactions alone decide what is stored. The built-in
// adapter is github.com/mashiro/urdr/store/postgres. Optional external
// coordination (Signal and Leases) is in github.com/mashiro/urdr/coord.
package store

import (
	"context"
	"errors"
	"iter"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
)

// Store is what a database adapter implements, composed of one interface
// per concern.
type Store interface {
	Database
	Events
	Log
	Followers
	Views
	Uniques
	Steps
	Rebuild
	Overview
	Timers
	RequestQueue
	Notices
}

// Database manages schema migrations, tracing, shard configuration, and
// error classification.
type Database interface {
	// Source returns the durable identity of this logical database. Restore it
	// with the data; never run two writable clones as independent sources.
	Source(ctx context.Context) (string, error)

	// Shards returns the number of logical shards in the event log (e.g. 64).
	Shards() int

	// Migrate creates urdr's tables and then, in the same transaction when
	// possible, runs also when non-nil (for application SQL tables). Safe to
	// run concurrently and repeatedly.
	Migrate(ctx context.Context, also func(context.Context, Tx) error) error

	// Ping verifies the database is reachable.
	Ping(ctx context.Context) error

	// Trace configures the tracer provider used for background spans.
	Trace(tp trace.TracerProvider)

	// IsUniqueViolation reports whether err is a unique constraint violation.
	IsUniqueViolation(err error) bool

	// IsTransient reports whether err is a retryable database failure (lost
	// connection, serialization failure 40001, deadlock, timeout).
	IsTransient(err error) bool
}

// Events stores stream events, snapshots, and command deduplication outcomes.
type Events interface {
	// Load yields a stream's events in the range, in ascending version order
	// (or newest first when r.Newest is set).
	Load(ctx context.Context, stream StreamRef, r Range) iter.Seq2[Record, error]

	// LoadFromSnapshot loads the latest snapshot for stateVersion at or before
	// upTo (0 for any) together with all events after that snapshot's version
	// (up to upTo when > 0), in a single round trip where possible.
	LoadFromSnapshot(ctx context.Context, stream StreamRef, stateVersion string, upTo uint64) (Snapshot, bool, []Record, error)

	// Event returns the stored event at key (ErrUnknownPosition if missing or
	// deleted).
	Event(ctx context.Context, key EventKey) (Record, error)

	// Streams lists streams that have events in UTF-8 byte order of their ids,
	// reading one row per listed stream.
	Streams(ctx context.Context, f StreamFilter) ([]StreamInfo, error)

	// LoadSnapshot returns a stream's snapshot for stateVersion at or before
	// upTo (0 for any).
	LoadSnapshot(ctx context.Context, stream StreamRef, stateVersion string, upTo uint64) (Snapshot, bool, error)

	// Append executes a command atomically in one SERIALIZABLE transaction:
	// refuses deleted streams (ErrDeleted), checks/reserves command id
	// (ErrDuplicateCommand, as a *DuplicateCommandError when the store has
	// the recorded outcome at hand), checks expected stream versions
	// (ErrVersionConflict), increments shard sequence(s), inserts events,
	// applies a.Uniques and a.Views, stores a.Snapshots, calls inline if
	// non-nil, and records a.Outcome. Returns the appended records in write
	// order.
	//
	// A store may call inline before the append is confirmed, so that what
	// inline executes travels with the append: the records then are as they
	// will be stored but for their sequences (Seq is 0), and an inline that
	// needs those returns ErrUnconfirmed to be called again with them. An
	// append without an event has no record to tell it by: inline is called
	// for it only once it is confirmed.
	// Whenever inline is called, what it executes through its Tx is stored
	// with the events or not at all, and its reads are answered in the
	// append's transaction. inline may be called more than once, and for an
	// append that is refused.
	Append(ctx context.Context, a Append, inline func(context.Context, Tx, []Record) error) ([]Record, error)

	// Delete atomically deletes a stream's events, snapshots, unique claims,
	// and steps and records it as deleted so future Append fails with
	// ErrDeleted. Returns ErrBehind if any named follower has not passed the
	// stream's last event on its shard.
	Delete(ctx context.Context, stream StreamRef, followers []string) error

	// Reject records a rejected command's outcome (ErrDuplicateCommand if the
	// key is already recorded within retention, as a *DuplicateCommandError
	// when the store has the recorded outcome at hand). With at it records
	// the outcome only while each of those streams is at its version, the
	// state the command was rejected on, and returns ErrVersionConflict for
	// a key that is free otherwise.
	Reject(ctx context.Context, o Outcome, at []StreamVersion, retention time.Duration) error

	// Outcome returns the recorded outcome for key, ignoring entries older
	// than retention (0 keeps forever).
	Outcome(ctx context.Context, key string, retention time.Duration) (Outcome, bool, error)

	// Purge deletes recorded command outcomes older than retention.
	Purge(ctx context.Context, retention time.Duration) error
}

// Log reads events from the sharded log for subscriptions, watches, and
// diagnostics.
type Log interface {
	// ShardHeads returns the current sequence number of each shard (len == Shards()).
	ShardHeads(ctx context.Context) ([]uint64, error)

	// ReadShardAfter reads up to limit events on shard with seq > afterSeq in
	// ascending seq order.
	ReadShardAfter(ctx context.Context, shard int16, afterSeq uint64, limit int) ([]Record, error)

	// ReadAfter reads up to limit events across shards (all shards when empty)
	// after cursor, preserving sequence order within every shard and returning
	// the updated cursor. Shard heads are merged by (StoredAt, Shard); wall
	// time is not a global order and never overrides per-shard sequence order. Returns ErrUnknownPosition if cursor names a seq ahead
	// of a shard's head.
	ReadAfter(ctx context.Context, cursor Cursor, shards []int16, limit int) (records []Record, next Cursor, err error)

	// ReadLatest reads up to limit most recent events across all shards in
	// chronological order together with the current shard heads as cursor.
	ReadLatest(ctx context.Context, limit int) (records []Record, cursor Cursor, err error)
}

// Followers advances sharded background views, SQL projections, reactors,
// and relays, and manages leases, failures, pauses, and skipped events.
type Followers interface {
	// HeartbeatWorker registers a process for one follower scope and returns
	// non-expired members sorted by ID. TTL is measured by the database clock;
	// ttl <= 0 withdraws this member. Disabled lists groups it cannot process.
	// Membership only influences lease placement, never transaction correctness.
	HeartbeatWorker(ctx context.Context, scope string, worker Worker, ttl time.Duration) ([]Worker, error)

	// BehindShards returns the subset of shards (all shards when empty) where
	// urdr_shards.seq > urdr_followers.seq for name.
	BehindShards(ctx context.Context, name string, shards []int16) ([]int16, error)

	// AdvanceShard, in one SERIALIZABLE transaction for (projection, shard):
	// reads up to limit events on shard after the follower's recorded seq,
	// calls apply, and advances urdr_followers.seq. Returns how many events
	// were applied and committed: fewer than limit when the shard had no
	// more.
	AdvanceShard(ctx context.Context, projection string, shard int16, limit int, versioned bool, apply AdvanceFunc) (n int, err error)

	// AdvanceShards applies a bounded batch across the given shards atomically.
	// Records are ordered by shard then sequence, with at most limit in total.
	// Duplicate shard IDs are ignored; an empty set does no work. Callbacks may
	// be retried and must keep their effects in tx. An error rolls back every
	// view change and checkpoint. AdvanceShard isolates a failing shard.
	// more reports whether the shards may have events after the batch's:
	// when it is false, they had none.
	AdvanceShards(ctx context.Context, projection string, shards []int16, limit int, versioned bool, apply AdvanceFunc) (n int, more bool, err error)

	// ReactShard reads up to limit events on shard after the reactor's
	// recorded seq, calls react outside a write transaction, and commits
	// write + CAS urdr_followers.seq for the events reported done. While the
	// reactor is paused it reads nothing and returns paused=true.
	ReactShard(ctx context.Context, reactor string, shard int16, limit int, react ReactFunc) (read, done int, paused bool, err error)

	// ReactRecords is ReactShard for events the caller has: records are the
	// events of shard after from, in order and with none left out, as an
	// append returned them. It reads nothing: not whether the reactor is
	// paused, which the progress tells, and not the steps recorded for the
	// events, of which react is given none; it is for events no reaction
	// was begun for. It records progress as ReactShard does, and nothing
	// when the reactor's seq is not from.
	ReactRecords(ctx context.Context, reactor string, shard int16, from uint64, records []Record, react ReactFunc) (done int, paused bool, err error)

	// PassShard moves the reactor's seq on shard from from to to without a
	// reaction, when it is at from and the reactor is not paused, and
	// reports whether it did. It is for a caller that knows the events
	// after from up to to, and that the reactor reacts to none of them. A
	// reactor that has recorded no seq on the shard is at none.
	PassShard(ctx context.Context, reactor string, shard int16, from, to uint64) (passed bool, err error)

	// AcquireLease tries to acquire a distributed lease for name using
	// external coord.Leases when configured or PostgreSQL urdr_leases
	// otherwise.
	AcquireLease(ctx context.Context, name string) (coord.Lease, bool, error)

	// FollowerPositions reads current heads and committed follower positions, and
	// whether the follower is paused, in one snapshot for the requested shards. Unknown shards are omitted; duplicates
	// appear once. An empty request returns no positions.
	FollowerPositions(ctx context.Context, name string, shards []int16) ([]FollowerPosition, error)

	// Reached reports whether follower name has passed every key in keys
	// (ErrUnknownPosition if any key's seq exceeds its shard's head).
	Reached(ctx context.Context, name string, keys []EventKey) (bool, error)

	// RetryReaction retries a skipped event for reactor outside a write tx,
	// then atomically forgets the skipped entry and runs write.
	RetryReaction(ctx context.Context, reactor string, key EventKey, react RetryFunc) error

	// Retry atomically forgets a skipped event for name and passes it to apply.
	// What apply executes may be kept as in Replay.
	Retry(ctx context.Context, name string, key EventKey, apply func(context.Context, Tx, Record) error) error

	// SkipFailed skips the failing event for projection on key.Shard (or the
	// first failing shard when key.IsZero()), records it as skipped, advances
	// the shard cursor past it, forgets the failure, records RequestSkipFailed,
	// and announces NoticeAdvanced and NoticeResumed.
	SkipFailed(ctx context.Context, projection string, key EventKey, actor string) error

	// SkipReaction skips the failing event for reactor on key.Shard, records
	// it as skipped, advances the shard cursor past it, forgets the failure,
	// records RequestSkipFailed, and announces NoticeResumed. Refuses when
	// paused (ErrNotFailing).
	SkipReaction(ctx context.Context, reactor string, key EventKey, actor string) error

	// Seed initializes the shard cursors of each reactor named that has
	// none recorded yet, together: at 0 on every shard, or at the current
	// shard heads when newEventsOnly is true for the reactor. It does nothing
	// for a reactor that has cursors recorded.
	Seed(ctx context.Context, newEventsOnly map[string]bool) error

	// Progress reports aggregate progress across all shards for name.
	Progress(ctx context.Context, name string) (Progress, error)

	// Skip records, with the statements of tx, an event a follower gave up on.
	Skip(ctx context.Context, tx Writer, name string, key EventKey, reason string) error

	// Skipped returns all events name gave up on, ordered by RecordedAt then key.
	Skipped(ctx context.Context, name string) ([]Skipped, error)

	// ReportFailure records that follower f.Name (on shard f.Key.Shard) failed
	// on f.Key. For a reactor, returns paused=true without recording if the
	// reactor is paused.
	ReportFailure(ctx context.Context, reactor string, f Failure) (recorded Failure, paused bool, err error)

	// Failures returns all recorded failures ordered by Name and Shard.
	Failures(ctx context.Context) ([]Failure, error)

	// Resume clears all stopped failures for projection (ErrNotStopped if
	// none), records RequestResume, and announces NoticeResumed.
	Resume(ctx context.Context, projection, actor string) error

	// Pause pauses reactor across all shards (ErrPaused if already paused),
	// clears its failures, records RequestPause, and announces NoticeResumed.
	Pause(ctx context.Context, reactor, actor string) error

	// Unpause resumes a paused reactor (ErrNotPaused if not paused), records
	// RequestResume, and announces NoticeResumed.
	Unpause(ctx context.Context, reactor, actor string) error

	// Paused returns paused reactor names in byte order.
	Paused(ctx context.Context) ([]string, error)
}

// Steps checkpoints named side effects inside a reaction so retries do not
// repeat completed steps.
type Steps interface {
	Steps(ctx context.Context, reactor string, key EventKey) ([]Step, error)
	RecordStep(ctx context.Context, s Step) (Step, error)
	ForgetSteps(ctx context.Context, tx Writer, reactor string, key EventKey) error
}

// Rebuild tracks projection/view schema versions and resets or replays them.
type Rebuild interface {
	// Reset runs reset, clears all shard cursors, failures, and skipped events
	// for projection, and announces NoticeResumed. A store may keep what
	// reset executes as in Replay.
	Reset(ctx context.Context, projection string, tables []string, reset func(context.Context, Tx) error) error

	// Replay runs reset and applies every existing event of types (all types
	// when empty) in batches to apply. A store may keep what reset and apply
	// execute and send it later in the transaction, and run the replay again
	// when a kept statement fails: Exec then returns nil.
	Replay(ctx context.Context, projection string, types, tables []string, reset func(context.Context, Tx) error, apply func(context.Context, Tx, []Record) error) error

	ProjectionVersion(ctx context.Context, tx Tx, projection string) (ProjectionVersion, bool, error)
	// ProjectionVersions returns the stored versions of the projections
	// named that have one, read outside a transaction: what a process reads
	// when it starts, to find whether a projection is to be built.
	ProjectionVersions(ctx context.Context, projections []string) (map[string]ProjectionVersion, error)
	SetProjectionVersion(ctx context.Context, tx Tx, projection string, v ProjectionVersion) error
}

// Overview stores registered application metadata and recent event counts.
type Overview interface {
	Register(ctx context.Context, entries []RegistryEntry) error
	Registry(ctx context.Context) ([]RegistryEntry, error)
	RegistryData(ctx context.Context, entries []RegistryEntry) error
	Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (Activity, error)
}

// Timers stores scheduled commands and reactor timers.
type Timers interface {
	Schedule(ctx context.Context, s Scheduled) error
	ChangeTimer(ctx context.Context, tx Writer, c TimerChange) error
	Due(ctx context.Context, limit int) (due []Scheduled, next time.Duration, err error)
	Done(ctx context.Context, s Scheduled) error
	PutOff(ctx context.Context, s Scheduled) error
	Unschedule(ctx context.Context, key string) error
	Schedules(ctx context.Context, f ScheduleFilter) ([]Scheduled, error)
	CancelScheduled(ctx context.Context, key, actor string) error
	Overdue(ctx context.Context) (int, error)
}

// RequestQueue coordinates operator requests across stateless app processes.
type RequestQueue interface {
	Request(ctx context.Context, r Request) (uint64, error)
	ClaimRequests(ctx context.Context, names []string, limit int) ([]Request, error)
	ExtendRequest(ctx context.Context, id uint64) error
	FinishRequest(ctx context.Context, id uint64, failure string) error
	CancelRequest(ctx context.Context, id uint64) error
	Requests(ctx context.Context, f RequestFilter) ([]Request, error)
	PurgeRequests(ctx context.Context, age time.Duration) error
}

// Notices wakes processes when events, progress, schedules, resumes, or
// requests change.
type Notices interface {
	Listen(ctx context.Context, notify func(coord.Notice)) error
	// SeenHeads returns, for each shard, a sequence number its log has
	// reached, without reading: at least that of every event of another
	// process that Listen has told of (NoticeEvents, and whatever was
	// there at NoticeListening). It may lack the events its own process
	// appended, which Append returned. It is nil while no Listen has seen
	// the heads.
	SeenHeads() []uint64
}

// RecordTimeout bounds how long ReactShard takes to commit completed
// reactions when shutting down.
const RecordTimeout = 5 * time.Second

// AdvanceFunc applies a shard batch inside AdvanceShard's transaction. A
// store may keep what it gives tx.Exec and send it with the round's
// checkpoint and commit: Exec then returns nil for a statement that has yet
// to fail. A store that does so calls the function again for a round whose
// kept statement failed, with a tx whose Exec sends each statement and
// returns its failure, so that the function can say which record's it was.
type AdvanceFunc func(ctx context.Context, tx Tx, records []Record, version *ProjectionVersion) error

// ReactFunc reacts to a shard batch outside a write transaction. steps are
// the steps recorded for the records' events when the store read them, in
// the order of their events: a reaction whose event has none there runs its
// steps without reading them first. write gives the statements to record
// with the progress; it may be called before the store knows that the
// progress is still the reaction's to record, and again when the
// transaction is run again.
type ReactFunc func(ctx context.Context, records []Record, steps []Step) (done int, write func(context.Context, Writer) error, err error)

// RetryFunc retries a skipped event outside a write transaction.
type RetryFunc func(ctx context.Context, r Record) (write func(context.Context, Writer) error, err error)

// ProjectionVersion records a projection's schema version and DDL digest.
type ProjectionVersion struct {
	Version int64
	Digest  string
}

// Failure is a background projection or reactor failing on an event on a shard.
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
	KindProjection Kind = "projection"
	KindReactor    Kind = "reactor"
	KindCommand    Kind = "command"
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
// that triggered it: by Key among the events of one shard, and by StoredAt,
// the event's, among those of different shards.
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
	CausedBy      EventKey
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
	// Source is populated when a record crosses a database boundary.
	Source  string
	Stream  StreamRef
	Version uint64
	Shard   int16
	Seq     uint64
	// RecordedAt is the time of the event, by the clock of the process that
	// appended it.
	RecordedAt time.Time
	// StoredAt is the store's clock at the append, set on a record read from
	// the log and on those an append returns, not on those an inline
	// callback has before the append. An event appended after another was stored has a later
	// StoredAt whichever processes appended them, which RecordedAt does not
	// promise: it orders the events of different shards.
	StoredAt     time.Time
	Data         []byte
	Case         string
	TraceContext string
	Metadata     Metadata
	// Decoded optionally carries the already-decoded event message in memory
	// (e.g. from Append to inline projections and state cache) so callers
	// avoid redundant protobuf unmarshaling.
	Decoded any
}

// Key returns the event's EventKey.
func (r Record) Key() EventKey { return EventKey{Shard: r.Shard, Seq: r.Seq} }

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
	Views   []ViewMutation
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
	ErrBehind           = errors.New("urdr: a projection or reactor has not passed the stream's events")
	ErrNotSkipped       = errors.New("urdr: the event was not skipped")
	ErrNotStopped       = errors.New("urdr: the projection has not stopped")
	ErrPaused           = errors.New("urdr: the reactor is already paused")
	ErrNotPaused        = errors.New("urdr: the reactor is not paused")
	ErrNotFailing       = errors.New("urdr: it does not fail on the event")
	ErrNotPending       = errors.New("urdr: the request is not pending")
	ErrNotScheduled     = errors.New("urdr: no command is scheduled with the key")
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
