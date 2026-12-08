// Package store is the contract between urdr and a database adapter: the
// database that holds the events, whose transactions alone decide what is
// stored. An adapter, such as github.com/mashiro/urdr/store/postgres, is
// a package under this one and implements Store; applications only pass
// one to urdr.New. What an adapter may take from another service to learn
// of changes sooner or spare work, a Signal and Leases, is package
// github.com/mashiro/urdr/coord.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"iter"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"

	"github.com/mashiro/urdr/coord"
)

// Store is what a database adapter implements, made of one interface for
// each component.
type Store interface {
	Database
	Events
	Log
	Followers
	Steps
	Rebuild
	Overview
	Timers
	RequestQueue
	Notices
}

// Database is the database that holds the events and the application's
// inline read models.
type Database interface {
	// Migrate creates urdr's own tables and then, in the same transaction,
	// runs also when it is not nil (the application's tables). It is safe
	// to run concurrently and repeatedly: concurrent calls take turns.
	Migrate(ctx context.Context, also func(context.Context, *sql.Tx) error) error

	// DB is the database through database/sql, for the application's
	// queries.
	DB() *sql.DB

	// InTransaction reports whether a call with ctx joins a transaction
	// of the adapter's that ctx carries and that has not committed, as a
	// SQLite reaction's commands join the reaction's: what such a call
	// reads or appends may still be rolled back. It is false for a context
	// that carries none.
	InTransaction(ctx context.Context) bool

	// Trace sends the adapter's spans to the provider's tracer from then
	// on: those of the work no request's span is around (the rounds of
	// projections and reactors that have events to read, the notices
	// published, what else the adapter does by itself), each the parent
	// of the statements it runs. urdr.New
	// calls it when an extension set the App's tracer provider, with
	// that provider; an adapter that was not told uses the global
	// provider. A round that finds nothing to do leaves no span.
	Trace(tp trace.TracerProvider)

	// IsUniqueViolation reports whether an error from an inline projection
	// is the database rejecting a duplicate unique value.
	IsUniqueViolation(err error) bool

	// IsTransient reports whether an error, e.g. from a projection's
	// handler, is the database failing for a while (a lost connection, a
	// deadlock, a serialization failure, a busy database) rather than
	// refusing what was done: doing it again may succeed.
	IsTransient(err error) bool
}

// Events stores the streams' events, their snapshots and the commands'
// outcomes.
type Events interface {
	// Load returns a stream's events in the range, in version order, or
	// newest first when r.Newest is set. It reads them while the sequence
	// is ranged over, holding a connection until the loop ends; a failure
	// is the sequence's last pair, with a zero Record.
	Load(ctx context.Context, stream StreamRef, r Range) iter.Seq2[Record, error]

	// Event returns the event at the position (ErrUnknownPosition when
	// there is none, or its stream was deleted).
	Event(ctx context.Context, position uint64) (Record, error)

	// Streams lists the streams that have events, in the byte order of
	// their ids (UTF-8), with each one's latest version and when its last
	// event was stored. It reads one row for each stream listed, not their
	// events.
	Streams(ctx context.Context, f StreamFilter) ([]StreamInfo, error)

	// LoadSnapshot returns a stream's snapshot written for the state
	// version, if there is one at or before version upTo (any when upTo is
	// 0).
	LoadSnapshot(ctx context.Context, stream StreamRef, stateVersion string, upTo uint64) (Snapshot, bool, error)

	// LoadFromSnapshot reads the stream's latest snapshot written for
	// stateVersion at or before version upTo (any when upTo is 0), followed
	// by every event after it up to and including upTo (DataOnly, ReuseData),
	// in one round trip when supported. If a snapshot exists it calls
	// onSnapshot before yielding events; if onSnapshot returns false (e.g.
	// the snapshot could not be decoded), it falls back to yielding every
	// event from the beginning up to upTo.
	LoadFromSnapshot(ctx context.Context, stream StreamRef, stateVersion string, upTo uint64, onSnapshot func(Snapshot) bool) iter.Seq2[Record, error]

	// SaveSnapshot stores a stream's snapshot for the state version unless
	// a later one is stored.
	SaveSnapshot(ctx context.Context, stream StreamRef, stateVersion string, s Snapshot) error

	// Append, in one transaction: refuses a deleted stream (ErrDeleted),
	// reserves the command's outcome when there is one
	// (ErrDuplicateCommand when its key is already recorded and not older
	// than the retention, even when a stream has moved on), appends each write's events at
	// the versions after its expected one (ErrVersionConflict when a
	// stream has moved on), runs what inline gives for the appended records (none when the
	// writes have no event): the statements inline.Queue returns, in
	// order, then inline.Tx, and records the outcome's versions and
	// position. It returns the appended records, in the order of the
	// writes; the positions of a write's events grow in its order. A
	// refused append stores nothing and runs none of inline's statements,
	// and an error of inline's (Queue's, a statement's as the statement's
	// Err makes it, Tx's) stores nothing either and is returned as it is.
	// With no inline.Tx, an adapter may send the statements with the
	// events, without waiting for the events' answer.
	Append(ctx context.Context, a Append, inline Inline) ([]Record, error)

	// Delete deletes a stream's events and snapshots and the steps
	// recorded for its events (Steps), and records that it was deleted, so
	// that Append refuses it from then on (ErrDeleted); no append that
	// has not committed when Delete returns leaves an event of the stream.
	// It is ErrBehind while one of the named projections or reactors has
	// not passed the stream's last event: with nothing changed when one
	// had not when Delete began, and otherwise (an event appended while
	// Delete ran, on an adapter that does not hold appends back) with the
	// stream recorded deleted and its events kept, which a later Delete
	// deletes once they are passed. An adapter may record the stream
	// deleted before it deletes the events, in another transaction: a
	// Delete that fails or stops between the two leaves the same.
	// Deleting a stream with no events records it all the same.
	Delete(ctx context.Context, stream StreamRef, followers []string) error

	// Reject records a rejected command's outcome (ErrDuplicateCommand when
	// its key is already recorded and not older than the retention).
	Reject(ctx context.Context, o Outcome, retention time.Duration) error

	// Outcome returns the outcome recorded for a key, ignoring one older
	// than the retention (0 keeps outcomes forever).
	Outcome(ctx context.Context, key string, retention time.Duration) (Outcome, bool, error)

	// Purge deletes outcomes older than the retention.
	Purge(ctx context.Context, retention time.Duration) error
}

// Log reads the events of every stream in the one order projections,
// reactors and subscribers read them.
type Log interface {
	// ReadAfter reads up to limit events after the event at the position
	// (from the first when it is 0), in the order Advance reads them, and
	// reports whether committed events are held back
	// (ErrUnknownPosition when no event has the position).
	ReadAfter(ctx context.Context, position uint64, limit int) (records []Record, held bool, err error)

	// ReadLatest reads the last limit events ReadAfter would read now, in
	// its order, so that ReadAfter after the last of them reads every event
	// after them.
	ReadLatest(ctx context.Context, limit int) ([]Record, error)
}

// Followers moves projections and reactors along the log, records how far
// each one is, what each fails on and the events each gave up on, and
// carries out operators' answers to a failure and their pausing of a
// reactor.
type Followers interface {
	// Advance, in one transaction and exclusively for the projection: reads
	// up to limit events after the projection's position, passes them to
	// apply (apply.Queue's statements, in order, then apply.Tx), and
	// records the new position. It never passes over an event whose
	// transaction has not committed, so no event is skipped. With
	// versioned, apply is also passed the version of the projection's
	// tables as ProjectionVersion would return it in the transaction, so
	// that checking it costs the round no statement of its own. With no
	// apply.Tx, an adapter may pipeline BEGIN, the lock and read, and the
	// statements, position update and COMMIT together, without waiting for
	// each one's answer. It returns how many events it read,
	// and whether committed events are held back until an older
	// transaction ends (which Listen may not announce); an error from
	// apply, or a statement's as its Err makes it, is returned as is,
	// with nothing recorded and none of the statements applied. It returns events read and no error only once its
	// transaction committed, with the projection past the events it
	// passed to apply: when another process recorded them first, or
	// whether it committed is not known, it returns none read or an
	// error. Recording the position forgets the projection's failure
	// (ReportFailure) unless the event it failed on is still ahead, and
	// announces coord.NoticeResumed when the failure had stopped it.
	Advance(ctx context.Context, projection string, limit int, versioned bool, apply Apply) (n int, held bool, err error)

	// React, while the process holds the reactor's lease among the
	// processes the adapter serves (one, for an adapter meant for one
	// process): reads up to limit
	// events after its position, as Advance does, and passes them to react
	// outside any transaction that has written anything, so that react's
	// side effects, however long they take, neither hold a write lock nor
	// hold back other transactions' events. react returns how many of the
	// events it is done with and what to write for them (nil for nothing);
	// React then, in one transaction, runs write and records the position
	// of the last of them, and passes react the rest, until it is done with
	// all of them. It returns how many events it read and how many react was
	// done with (and recorded), and whether committed events are held back.
	// Like Advance, recording a position forgets the reactor's failure
	// unless the event it failed on is still ahead.
	// When react fails, the events it reports done are recorded first (with
	// write), and its error is returned as is; an error from write is
	// returned with nothing recorded for the events not done. What react
	// was done with is recorded even when ctx has ended, within
	// RecordTimeout.
	// The lease (a lock of the database, or one of the adapter's Leases)
	// spares other processes the reactions; React records the position
	// only if it is still where the events were read after, so that of
	// two processes that reacted to the events at once (two that held the
	// lease, or two on the database of an adapter meant for one), one
	// records, with its write, and the other's write (its timer changes,
	// what it gave up on, the steps it forgets) is rolled back and its
	// events count as not done.
	// The events are those after the position recorded under partition:
	// the reactor's own name, or one of its partitions' (Seed). While the
	// reactor is paused (Pause) React reads nothing and reports paused,
	// which costs it no statement beside the ones it runs anyway. A pause
	// made while react has events is found by the statement that next
	// records a position, when that statement can tell, and otherwise
	// when a notice of it comes (the adapter's look at the database for
	// what its Signal lost too) or, at the latest, once react is done
	// with the events read: React then reports paused, or fewer events
	// done than read, and passes react no more of them. What react was
	// done with before stays recorded, and its error is returned as is.
	React(ctx context.Context, reactor, partition string, limit int, react ReactFunc) (read, done int, held, paused bool, err error)

	// Reached reports whether the projection or reactor partition has
	// passed the event at the position (ErrUnknownPosition when there is
	// no such event).
	Reached(ctx context.Context, name string, position uint64) (bool, error)

	// RetryReaction, under the name's lease as React is: passes the
	// event the named reactor gave up on at the position (ErrNotSkipped when
	// it did not) to react, with nothing written meanwhile, then in one
	// transaction forgets that it gave up on it and runs the write react
	// returns (ErrNotSkipped, with nothing written, when another process
	// forgot it meanwhile). When the event's stream was deleted since, react is not
	// called and the entry is only forgotten, with the steps recorded for
	// the reactor's reaction to the event (Steps). An error from react is
	// returned as is, with nothing changed.
	RetryReaction(ctx context.Context, name string, position uint64, react RetryFunc) error

	// Retry, in one transaction: forgets that the named projection or
	// reactor gave up on the event at the position (ErrNotSkipped when it
	// did not), and passes the event to apply, unless its stream was
	// deleted since (then there is nothing to apply). An error from apply is
	// returned as is, with nothing changed.
	Retry(ctx context.Context, name string, position uint64, apply func(context.Context, *sql.Tx, Record) error) error

	// SkipFailed, in one transaction and exclusively for the projection as
	// Advance is: when the projection fails on the event at the position
	// (on any event when it is 0), stopped on it or retrying it, and that
	// event is the next it reads (ErrNotFailing otherwise), records the
	// event as skipped with the failure's error, records the projection's
	// position at it (forgetting the failure), records a RequestSkipFailed
	// of the event by the actor that succeeded, and announces
	// coord.NoticeAdvanced and coord.NoticeResumed.
	SkipFailed(ctx context.Context, projection string, position uint64, actor string) error

	// SkipReaction, in one transaction, after a reaction of the partition
	// in progress (under its lease, as React is): when the reactor partition is retrying the event at the
	// position (any event when it is 0) and has not passed it
	// (ErrNotFailing otherwise), records the event as skipped under the
	// reactor's name with the failure's error, records the partition's
	// position at it (forgetting the failure, and passing the other
	// partitions' events before it, which the partition had not recorded
	// yet), records a RequestSkipFailed of the event under the partition's
	// name by the actor that succeeded, and announces coord.NoticeResumed.
	//
	// A Pause of the reactor forgets the failure, so the event a paused
	// reactor's partition was failing on is not skipped (ErrNotFailing),
	// and the partition stays where it is. Of a SkipReaction and a Pause
	// at the same time, either the skip and the position are recorded
	// first, or the pause is first and nothing is skipped: no position
	// is recorded by a skip that read the failure before the reactor was
	// paused and commits after. The same holds for a Seed that forgets
	// the failure.
	SkipReaction(ctx context.Context, reactor, partition string, position uint64, actor string) error

	// Seed, in one transaction, moves a reactor onto the names it records
	// its positions under now (current: its own name, or its partitions'
	// names) from the ones it last had, which it records: each current name
	// goes on from the earliest position of those, unless it is already
	// further on. The earlier names keep their positions, so that a process still running
	// with them (a rolling deploy) goes on from where it was. When the
	// reactor has no names recorded, the earlier ones are its name and its
	// name followed by "#", but not current. It forgets the earlier names'
	// failures. Seeding the names recorded does nothing.
	//
	// With newEventsOnly, a reactor nothing is recorded for (no names,
	// and no position under its name or under its name followed by "#")
	// starts after the events that can be read as Seed runs instead of
	// from the first: each current name is recorded at the last event
	// Advance would read then. An event whose transaction had not
	// committed, or that was held back, is after that place, and is
	// reacted to. Its names are recorded with it, so that of the
	// processes seeding a new reactor at once, with and without
	// newEventsOnly, the first decides where it starts.
	Seed(ctx context.Context, reactor string, current []string, newEventsOnly bool) error

	// SeedNew is Seed for a reactor nothing is recorded for (no names,
	// and no position under its name or under its name followed by "#"),
	// which it starts as Seed does, at the first event or with
	// newEventsOnly after the last. For any other reactor it does
	// nothing: it moves none onto current and forgets no failure,
	// whatever names are recorded. It is for deciding where a new
	// reactor starts before the processes that run it do (App.Migrate),
	// while those of the deployment before may still run a reactor
	// under the names recorded, which only Seed changes.
	SeedNew(ctx context.Context, reactor string, current []string, newEventsOnly bool) error

	// Progress reports how far the named projection or reactor is.
	Progress(ctx context.Context, name string) (Progress, error)

	// Skip records, in a projection's or reactor's Advance transaction, an
	// event it gave up on.
	Skip(ctx context.Context, tx *sql.Tx, name string, position uint64, reason string) error

	// Skipped returns the events the named projection or reactor gave up
	// on, in position order.
	Skipped(ctx context.Context, name string) ([]Skipped, error)

	// ReportFailure, exclusively for the projection or reactor partition f
	// names as Advance is, records that it fails on the event at f.Position
	// (0 when it is not known): it stopped on it, or it retries it. A
	// failure recorded at the same position keeps its Since, and a stopped
	// one is not replaced by one that did not stop. Nothing is recorded
	// for an event it has passed, nor a stop on an event that is not the
	// next it reads (it was reset, or passed it, meanwhile). It returns the
	// failure recorded, or a zero Failure when it recorded none.
	//
	// reactor is the name of the reactor f names a partition of, and empty
	// for a projection. While that reactor is paused (Pause) nothing is
	// recorded, and ReportFailure reports paused: the failure is one the
	// pause forgets. Of a ReportFailure and a Pause of its reactor at the
	// same time, either the failure is recorded first and the pause
	// forgets it, or the pause is first and nothing is recorded: no
	// failure of a reactor's partition is left recorded by a transaction
	// that began before the reactor was paused.
	ReportFailure(ctx context.Context, reactor string, f Failure) (recorded Failure, paused bool, err error)

	// Failures returns the failures recorded, by name.
	Failures(ctx context.Context) ([]Failure, error)

	// Resume forgets the named projection's stopped failure (ErrNotStopped
	// when there is none), records it in the same transaction as a
	// RequestResume by the actor that succeeded, at the failure's
	// position, and announces coord.NoticeResumed.
	Resume(ctx context.Context, projection, actor string) error

	// Pause, in one transaction: records that the named reactor is paused
	// (ErrPaused when it already is), so that React reads nothing for it,
	// under any of its names and in any process, until Unpause; forgets
	// the failures recorded under its name and under its name followed by
	// "#" (its partitions', whatever their number), and ReportFailure
	// records none for them until Unpause; records a RequestPause of the
	// reactor by the actor that succeeded; and announces
	// coord.NoticeResumed, for the processes to look again. It does not
	// wait for a reaction in progress, whose position React records as
	// usual. A reactor nothing else is recorded for can be paused, before
	// it is seeded.
	Pause(ctx context.Context, reactor, actor string) error

	// Unpause, in one transaction: forgets that the named reactor is
	// paused (ErrNotPaused when it is not), so that a failure after it is
	// recorded, and counts from then; records a RequestResume of the
	// reactor by the actor that succeeded; and announces
	// coord.NoticeResumed.
	Unpause(ctx context.Context, reactor, actor string) error

	// Paused returns the names of the reactors that are paused, in the
	// byte order of the names.
	Paused(ctx context.Context) ([]string, error)
}

// Steps keeps the results of the steps of reactions (urdr.Step), so that
// a reaction that runs again for its event goes on after the steps done.
// A step is recorded under its reactor's name, whatever its partitions,
// its event's position and its own name.
type Steps interface {
	// Steps returns the steps recorded for the named reactor's reaction
	// to the event at the position, in the byte order of their names.
	Steps(ctx context.Context, reactor string, position uint64) ([]Step, error)

	// RecordStep records the step, in a transaction of its own, unless
	// one is recorded for its reactor, position and name, which then
	// stays as it is: of two processes that record the same step, the
	// first one's is recorded. It returns the step recorded: s, or the
	// earlier one (s too when the earlier one was forgotten meanwhile).
	RecordStep(ctx context.Context, s Step) (Step, error)

	// ForgetSteps deletes, in the transaction (the one that records the
	// reactor's position past the event, or forgets that it gave up on
	// it), the steps recorded for the named reactor's reaction to the
	// event at the position.
	ForgetSteps(ctx context.Context, tx *sql.Tx, reactor string, position uint64) error
}

// Rebuild records which version of a projection's tables is built, and
// builds them again: it empties them and starts the projection over, or
// applies every event to them at once.
//
// What empties the tables is reset, with the names of the tables it drops
// and creates (a projection's WithSchema), or none when it only empties
// tables made elsewhere (WithReset). An adapter whose database commits a
// transaction that runs DDL builds the named tables apart, with reset and
// apply running where the tables' names are theirs alone, and puts them
// in place of the old ones at once; reset then sees none of the old
// tables.
type Rebuild interface {
	// Reset, in one transaction and exclusively for the projection: runs
	// reset and forgets the projection's position, the events it skipped
	// and its failure, so that it starts over from the first event, and
	// announces coord.NoticeResumed.
	Reset(ctx context.Context, projection string, tables []string, reset func(context.Context, *sql.Tx) error) error

	// Replay, in one transaction that holds back appends until it ends
	// and exclusively for the projection as Reset is: runs reset, then
	// passes every event of the stream types to apply, in the order
	// Advance reads them, a batch at a time.
	Replay(ctx context.Context, projection string, types, tables []string, reset func(context.Context, *sql.Tx) error, apply func(context.Context, *sql.Tx, []Record) error) error

	// ProjectionVersion returns, in the transaction, the version of the
	// projection's tables that SetProjectionVersion recorded, and whether
	// one is recorded.
	ProjectionVersion(ctx context.Context, tx *sql.Tx, projection string) (ProjectionVersion, bool, error)

	// SetProjectionVersion records, in the transaction, the version of the
	// projection's tables.
	SetProjectionVersion(ctx context.Context, tx *sql.Tx, projection string, v ProjectionVersion) error
}

// Overview keeps what the applications registered and counts the events
// stored lately, for a console that reads the database.
type Overview interface {
	// Register records the entries, in one transaction: an entry with the
	// kind, name and digest of one already recorded updates its Version
	// and LastSeenAt instead. Data, Digest and Version are the caller's;
	// the times are the adapter's.
	Register(ctx context.Context, entries []RegistryEntry) error

	// Registry returns every entry recorded, without its Data, by kind,
	// name and when it was first seen.
	Registry(ctx context.Context) ([]RegistryEntry, error)

	// RegistryData sets the Data of the entries, recorded with their kinds,
	// names and digests.
	RegistryData(ctx context.Context, entries []RegistryEntry) error

	// Activity counts the events stored since the time, by stream type,
	// union case and the bucket of their time (its offset from since,
	// divided by bucket), among the latest limit events.
	Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (Activity, error)
}

// Timers keeps scheduled commands and reactors' timers, and hands out the
// due ones to one process at a time.
type Timers interface {
	// Schedule records a command to run when due; a key already scheduled
	// keeps its first schedule.
	Schedule(ctx context.Context, s Scheduled) error

	// ChangeTimer, in the transaction (a reactor's), schedules or cancels
	// a reactor's timer: unless the timer's last recorded change is from
	// c.Position's event or one read after it (TimerChange.Position),
	// which leaves everything as it is, it deletes
	// the command scheduled under c.Timer, if there is one, records c's
	// position as the timer's last change, and schedules c.Schedule under
	// the timer when it is not nil. The last change stays recorded once
	// the command has run or was canceled.
	ChangeTimer(ctx context.Context, tx *sql.Tx, c TimerChange) error

	// Due returns up to limit scheduled commands that are due, claiming
	// them for a while so that another process's Due does not return them
	// too (one not done or put off in that time is due again), with their
	// Claim, and how long until the earliest later one is (negative when
	// there is none).
	Due(ctx context.Context, limit int) (due []Scheduled, next time.Duration, err error)

	// Done deletes a scheduled command that Due returned, once it ran,
	// while Due's claim on it stands (s.Key and s.Claim): a command
	// canceled meanwhile, scheduled again under the key, or claimed again
	// after the claim ran out, is left as it is.
	Done(ctx context.Context, s Scheduled) error

	// PutOff makes a scheduled command that Due returned due again later,
	// while Due's claim on it stands, as Done does: a second after the
	// first time it is put off, and twice as long after each time since,
	// up to an hour. The delays are what urdr tells an operator a failing
	// command waits (docs/OPERATIONS.md), so every adapter has the same.
	PutOff(ctx context.Context, s Scheduled) error

	// Unschedule deletes a scheduled command, whether or not it is claimed.
	Unschedule(ctx context.Context, key string) error

	// Schedules returns the scheduled commands the filter names, with Next
	// and Attempts, the soonest first.
	Schedules(ctx context.Context, f ScheduleFilter) ([]Scheduled, error)

	// CancelScheduled deletes the scheduled command with the key
	// (ErrNotScheduled when there is none) and records, in the same
	// transaction, a RequestUnschedule of it by the actor that succeeded,
	// named by the key.
	CancelScheduled(ctx context.Context, key, actor string) error

	// Overdue counts the scheduled commands that are due and not yet run.
	Overdue(ctx context.Context) (int, error)
}

// RequestQueue keeps the work requested of the processes running the
// application (rebuilding a projection, retrying a skipped event) and
// hands each one to one process.
type RequestQueue interface {
	// Request records a request for the work r names (Kind, Name, Position
	// and Actor), pending, returns its id, and announces
	// coord.NoticeRequested.
	Request(ctx context.Context, r Request) (uint64, error)

	// ClaimRequests claims up to limit pending requests for the names,
	// oldest first, for RequestClaim, so that no other process runs them
	// too: one whose claim runs out is pending again until it was claimed
	// RequestClaims times, and one that no process claimed by
	// RequestExpiry after it was made is expired.
	ClaimRequests(ctx context.Context, names []string, limit int) ([]Request, error)

	// ExtendRequest claims the running request for RequestClaim more.
	ExtendRequest(ctx context.Context, id uint64) error

	// FinishRequest records that the claimed request succeeded, or failed
	// with the error when it is not empty, also when it was canceled
	// while its claim had run out.
	FinishRequest(ctx context.Context, id uint64, failure string) error

	// CancelRequest cancels a pending request (ErrNotPending when it is
	// not). A request whose claim ran out while its process still ran it
	// is pending, and FinishRequest records how it ended over the cancel.
	CancelRequest(ctx context.Context, id uint64) error

	// Requests returns the requests the filter names, newest first.
	Requests(ctx context.Context, f RequestFilter) ([]Request, error)

	// PurgeRequests deletes the requests that finished or expired, made
	// longer ago than the age.
	PurgeRequests(ctx context.Context, age time.Duration) error
}

// Notices tells the process what changed, in it and in the other
// processes, as Notices, so that it need not wait to poll for it.
type Notices interface {
	// Listen calls notify with coord.NoticeListening once it is
	// listening, then with what changed, until ctx ends or the database
	// fails. Once ctx ends it returns ctx's error. It learns of changes
	// from the adapter's Signal and, since a Signal may lose notices or
	// fail, by looking at the database every so often as well: a change no
	// notice told of is found then, later. It is listening once its Signal
	// is, so that a change made after coord.NoticeListening is told of at
	// once, or after a second when the Signal is not listening by then: the
	// looks at the database are what it has until it is.
	Listen(ctx context.Context, notify func(coord.Notice)) error
}

// RecordTimeout bounds how long React takes to record what react was done
// with after its context ends, as the process stops: the reactions are
// done, and repeating them is what recording avoids.
const RecordTimeout = 5 * time.Second

// Apply is what Advance runs for the events it reads, in its transaction,
// before recording the projection's new position. version is the version
// of the projection's tables recorded (SetProjectionVersion), or nil when
// none is or Advance was not asked for it.
type Apply struct {
	// Queue, when not nil, returns the statements to run for the records.
	// When Tx is nil, an adapter may run the round without opening a
	// database/sql transaction and pipeline the statements with the
	// position update and COMMIT.
	Queue func(ctx context.Context, records []Record, version *ProjectionVersion) ([]Statement, error)
	// Tx, when not nil, runs in the transaction after Queue's statements.
	Tx func(ctx context.Context, tx *sql.Tx, records []Record, version *ProjectionVersion) error
}

// Run runs, in the transaction, the statements Queue returns for the
// records and then Tx, returning how many statements Queue returned.
func (a Apply) Run(ctx context.Context, tx *sql.Tx, records []Record, version *ProjectionVersion) (int, error) {
	n := 0
	if a.Queue != nil {
		stmts, err := a.Queue(ctx, records, version)
		if err != nil {
			return 0, err
		}
		n = len(stmts)
		if err := Exec(ctx, tx, stmts); err != nil {
			return n, err
		}
	}
	if a.Tx != nil {
		if err := a.Tx(ctx, tx, records, version); err != nil {
			return n, err
		}
	}
	return n, nil
}

// ReactFunc reacts to events read by React, returning how many of them it is
// done with and what to write for them, or nil when there is nothing; with
// an error, how many it was done with before the one it failed on.
type ReactFunc func(ctx context.Context, records []Record) (done int, write func(context.Context, *sql.Tx) error, err error)

// RetryFunc reacts again to an event, returning what to write for it, or
// nil when there is nothing.
type RetryFunc func(ctx context.Context, r Record) (write func(context.Context, *sql.Tx) error, err error)

// ProjectionVersion is the version of a projection's tables: what they
// hold (the application's WithVersion) and how they were created (the
// digest of its WithSchema, or empty).
type ProjectionVersion struct {
	Version int64
	Digest  string
}

// Failure is a projection or reactor partition failing on an event.
type Failure struct {
	// Name is the projection's or the reactor partition's name.
	Name string
	// Position is the event's position, or 0 when it is not known.
	Position uint64
	Error    string
	// Stopped is whether a projection stopped on the event and waits to be
	// resumed, rather than retrying it.
	Stopped bool
	// Since is when it began failing at the position, and UpdatedAt when
	// the failure was last reported.
	Since, UpdatedAt time.Time
}

// Kind is what a RegistryEntry describes.
type Kind string

const (
	KindStreamType Kind = "stream"
	KindUnion      Kind = "union"
	KindProjection Kind = "projection"
	KindReactor    Kind = "reactor"
	KindCommand    Kind = "command"
)

// RegistryEntry is one version of something an application registered, as
// Run records it.
type RegistryEntry struct {
	Kind Kind
	// Name is the stream type's, projection's or reactor's name, or the
	// union's or command's full name.
	Name string
	// Digest tells versions of the same name apart: the SHA-256 of Data,
	// in hex.
	Digest string
	// Data is what describes it, in binary protobuf: a urdr.v1.StreamType,
	// EventUnion, Projection, Reactor or CommandType.
	Data []byte
	// Version is urdr's version in the application that recorded it.
	Version string
	// FirstSeenAt is when it was first recorded, and LastSeenAt when it
	// was last.
	FirstSeenAt, LastSeenAt time.Time
}

// RequestKind is the work a Request asks for.
type RequestKind string

const (
	// RequestRebuild rebuilds the projection Name.
	RequestRebuild RequestKind = "rebuild"
	// RequestRetry retries the event at Position that the background
	// projection or reactor Name skipped.
	RequestRetry RequestKind = "retry"
	// RequestResume and RequestSkipFailed are no work: Resume and
	// SkipFailed record them as they resume the background projection
	// Name, which had stopped on the event at Position, so that the
	// requests list them. Unpause records a RequestResume too, of the
	// reactor Name it resumes, with no Position.
	RequestResume     RequestKind = "resume"
	RequestSkipFailed RequestKind = "skip_failed"
	// RequestPause is no work either: Pause records it as it pauses the
	// reactor Name.
	RequestPause RequestKind = "pause"
	// RequestUnschedule is no work either: CancelScheduled records it as
	// it deletes the scheduled command whose key is Name.
	RequestUnschedule RequestKind = "unschedule"
)

// RequestState is how far a Request is.
type RequestState int

const (
	// RequestPending: no process runs it yet.
	RequestPending RequestState = iota
	// RequestRunning: a process claimed it and runs it.
	RequestRunning
	RequestSucceeded
	RequestFailed
	RequestCanceled
	// RequestExpired: no process claimed it by RequestExpiry after it was
	// made, or the processes running it stopped RequestClaims times.
	RequestExpired
)

const (
	// RequestClaim is how long a claim on a request lasts unless the
	// process running it extends it.
	RequestClaim = time.Minute
	// RequestExpiry is how long after it was made a request that no
	// process claimed expires.
	RequestExpiry = 24 * time.Hour
	// RequestClaims is how many times a request is claimed: one whose
	// last claim ran out without it finishing expires, so that work that
	// stops its process is not run again forever.
	RequestClaims = 3
)

// Request is work requested of the processes running the application, for
// an operator: the one that runs Name runs it. A RequestResume,
// RequestSkipFailed, RequestPause or RequestUnschedule is a record of
// what was done at once, succeeded when made.
type Request struct {
	ID       uint64
	Kind     RequestKind
	Name     string
	Position uint64
	// Actor is who requested it.
	Actor string
	State RequestState
	// Error is why it failed.
	Error string
	// RequestedAt is when it was made, and FinishedAt when it succeeded,
	// failed or was canceled.
	RequestedAt, FinishedAt time.Time
}

// RequestFilter chooses requests: the one with the ID, or those of the
// Name (any without it) made before the request with the id Before (any
// without it), up to Limit (all without it); with Open, only those
// pending or running.
type RequestFilter struct {
	ID     uint64
	Name   string
	Before uint64
	Limit  int
	Open   bool
}

// MaxStepName is how many characters a step's name may have: urdr refuses
// a longer one before the step runs, so that an adapter can key a table
// by it.
const MaxStepName = 500

// Step is a step of a reaction, done: what it returned, recorded so that
// the reaction does not do it again.
type Step struct {
	// Reactor is the reactor's name, not a partition's, and Position the
	// position of the event reacted to.
	Reactor  string
	Position uint64
	// Name is the step's name within the reaction, the application's:
	// not empty, and of at most MaxStepName characters.
	Name string
	// Type is the full name of the result's message, and Data the result
	// in binary protobuf; both are empty for a step with no result.
	Type string
	Data []byte
}

// Scheduled is a command to run when due.
type Scheduled struct {
	// Key is the command's id.
	Key string
	// Timer names the reactor's timer the command is scheduled under, or is
	// empty for a command a request scheduled. ChangeTimer sets it.
	Timer string
	// Command is the command message's full name.
	Command string
	Data    []byte
	Due     time.Time
	// TraceContext is the W3C traceparent of the reaction that scheduled
	// the command, or empty.
	TraceContext string
	// Origin is what the command carries on to its events: the scheduling
	// reaction's event, its correlation id and its actor.
	Origin Origin
	// Next is when it is due next (Due, or later when it was put off or a
	// process claimed it to run it), and Attempts how many times it was
	// put off after failing: Schedules sets them.
	Next     time.Time
	Attempts int
	// Claim is until when Due claimed the command to run it, which Done
	// and PutOff check: Due sets it.
	Claim time.Time
}

// TimerName names a reactor's timer: TimerPrefix of the reactor, the
// command message's full name, which holds no /, and then the
// application's id, joined by /.
func TimerName(reactor, command, id string) string {
	return TimerPrefix(reactor) + command + "/" + id
}

// TimerPrefix begins the names of a reactor's timers: its name, with % and
// / written %25 and %2F so that it holds no /, and a /.
func TimerPrefix(reactor string) string {
	return timerEscaper.Replace(reactor) + "/"
}

// ParseTimer returns the reactor, command and application's id that
// TimerName joined into the name, and whether it is one.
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

// TimerChange is a change to a reactor's timer, which ChangeTimer makes.
type TimerChange struct {
	// Timer names the timer: its reactor, its command and the
	// application's id for it.
	Timer string
	// Position is the position of the event whose reaction made the
	// change. A timer's changes are ordered as the adapter's reactors read
	// their events, which is not always by position; a change from an
	// event read before the last change's is ignored. A reaction makes at
	// most one change to a timer, its last.
	Position uint64
	// Schedule is the command to schedule under the timer in place of the
	// one there, or nil to cancel it.
	Schedule *Scheduled
}

// ScheduleFilter chooses scheduled commands: those of the Command (any
// without it) scheduled under the Reactor's timers (any without it), due
// after the one with the Next and Key of After (from the first without
// After.Key), up to Limit (all without it).
type ScheduleFilter struct {
	Command string
	Reactor string
	After   Scheduled
	Limit   int
}

// StreamFilter chooses the streams of the Type whose ids begin with
// Prefix (any without it), after the one whose id is After (from the first
// without it), up to Limit (all without it).
// Prefix and After are UTF-8, as stream ids are.
type StreamFilter struct {
	Type   string
	Prefix string
	After  string
	Limit  int
}

// Bounds returns the ids the filter chooses as a range in byte order: from
// from, which is included when inclusive, up to to, which is not; an empty
// from with inclusive, or an empty to, leaves that end open.
func (f StreamFilter) Bounds() (from string, inclusive bool, to string) {
	from, inclusive = f.Prefix, true
	if f.After != "" && f.After >= f.Prefix {
		from, inclusive = f.After, false
	}
	return from, inclusive, successor(f.Prefix)
}

// successor returns the least string greater than every string that begins
// with prefix, in byte order, or empty when there is none (or prefix is
// empty). It changes whole runes, so that it stays valid UTF-8, which
// orders as the runes' code points do.
func successor(prefix string) string {
	rs := []rune(prefix)
	for i := len(rs) - 1; i >= 0; i-- {
		switch rs[i] {
		case utf8.MaxRune:
			continue
		case 0xD7FF:
			// The surrogates are not runes UTF-8 can hold.
			rs[i] = 0xE000
		default:
			rs[i]++
		}
		return string(rs[:i+1])
	}
	return ""
}

// StreamInfo is a stream that has events.
type StreamInfo struct {
	Stream StreamRef
	// Version is its last event's version, which is how many events it
	// has.
	Version uint64
	// UpdatedAt is when its last event was stored.
	UpdatedAt time.Time
}

// Origin is what a command carries on to the events it appends, besides
// itself: the event whose reaction sent it, the correlation id of what it
// belongs to, and who acted.
type Origin struct {
	// CausedBy is the position of the event whose reaction sent the
	// command, or 0 when a request did.
	CausedBy uint64
	// CorrelationID is shared by a request's command and everything that
	// follows from it.
	CorrelationID string
	// Actor is who acted, as the application names them, or empty.
	Actor string
}

// Metadata is where an event came from.
type Metadata struct {
	// Command is the full name of the command message that appended the
	// event.
	Command string
	// RunID identifies the run of the command that appended the event:
	// events appended together share it.
	RunID string
	Origin
}

// Progress is how far a projection or reactor is.
type Progress struct {
	// Position is the position of the last event it passed, or 0.
	Position uint64
	// Behind counts the events it has not passed yet.
	Behind uint64
	// Oldest is when the oldest of those was stored, or zero.
	Oldest time.Time
}

// Activity is what Activity counted.
type Activity struct {
	// Head is the position of the latest event, or 0.
	Head uint64
	// Counts are the events, by bucket, stream type and case.
	Counts []ActivityCount
	// Partial is whether the latest limit events were not all of those
	// stored since the time, so that the earlier buckets miss some.
	Partial bool
}

// ActivityCount counts the events of a stream type and case stored in a
// bucket.
type ActivityCount struct {
	Bucket     int
	StreamType string
	Event      string
	Count      int
}

// Skipped is an event a projection or reactor gave up on.
type Skipped struct {
	Position   uint64
	Error      string
	RecordedAt time.Time
}

// Snapshot is a stream's state at a version, encoded.
type Snapshot struct {
	Version uint64
	Data    []byte
}

// Collect reads a sequence of records, as Load returns, into a slice.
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
	// After and Before bound the versions, both exclusively; a 0 leaves
	// that bound open. Versions are stored as signed 64-bit integers, so an
	// After above math.MaxInt64 matches no event and a Before above it
	// leaves that bound open too.
	After, Before uint64
	// Limit, when positive, is the most events returned: the oldest of the
	// range, or the newest when Newest is set; zero or less is no limit. The
	// database applies it, so a page does not load the whole stream.
	Limit int
	// Newest returns the events in descending version order.
	Newest bool
	// DataOnly reads only each event's Version and Data, which is all that
	// building a state needs, and leaves the other fields zero but Stream.
	DataOnly bool
	// ReuseData lets an adapter hand out a Record.Data slice backed by a
	// buffer that the next iteration may overwrite. Callers that retain
	// Record.Data past the loop iteration must leave this false.
	ReuseData bool
}

// StreamRef names a stream.
type StreamRef struct {
	Type string
	ID   string
}

// String returns the stream's name, e.g. "cart-42".
func (s StreamRef) String() string { return s.Type + "-" + s.ID }

// Record is a stored event.
type Record struct {
	Stream     StreamRef
	Version    uint64
	Position   uint64
	RecordedAt time.Time
	Data       []byte
	// Decoded optionally carries the already-decoded (and upcast) event
	// from Append's NewEvent to inline projections and the state cache,
	// avoiding an immediate unmarshal; nil for records read from the store.
	Decoded any
	// Case is the event union's case the event was stored as.
	Case string
	// TraceContext is the W3C traceparent of the command that appended
	// the event, or empty.
	TraceContext string
	Metadata     Metadata
}

// NewEvent is an event to append.
type NewEvent struct {
	// Case is the event union's case, e.g. "item_added", stored alongside
	// the event for reading the table by hand.
	Case string
	Data []byte
	// Decoded optionally carries the already-decoded (and upcast) event to
	// the Record Append builds.
	Decoded any
}

// Append is what a command appends.
type Append struct {
	// Writes are what it appends to each of its streams: one, or more for
	// a command on several streams.
	Writes []Write
	// Outcome is recorded with the events when the command has a key.
	Outcome   *Outcome
	Retention time.Duration
	// TraceContext is the W3C traceparent of the command, or empty.
	TraceContext string
	// Metadata is stored with each event.
	Metadata Metadata
}

// Inline is what an append runs for the command's inline projections,
// in its transaction, after the events.
type Inline struct {
	// Queue, when not nil, returns the statements to run for the appended
	// records, which it is passed once they have their positions and
	// time: in the transaction, or before anything is sent when the
	// adapter decides those beforehand.
	Queue func(ctx context.Context, records []Record) ([]Statement, error)
	// Tx, when not nil, runs in the transaction after Queue's statements.
	Tx func(ctx context.Context, tx *sql.Tx, records []Record) error
}

// Run runs, in the transaction, the statements Queue returns for the
// records and then Tx: what an adapter that sends no statement ahead of
// another's answer does after appending the records.
func (in Inline) Run(ctx context.Context, tx *sql.Tx, records []Record) error {
	if in.Queue != nil {
		stmts, err := in.Queue(ctx, records)
		if err != nil {
			return err
		}
		if err := Exec(ctx, tx, stmts); err != nil {
			return err
		}
	}
	if in.Tx != nil {
		return in.Tx(ctx, tx, records)
	}
	return nil
}

// Statement is a statement a projection queued: SQL in the database's
// dialect, with its arguments as database/sql takes them.
type Statement struct {
	Query string
	Args  []any
	// Projection, Stream and Version name where a queued inline statement
	// came from when Fail is nil, avoiding a per-command closure.
	Projection string
	Stream     StreamRef
	Version    uint64
	// Fail, when not nil, makes the error Append or Advance returns of
	// the statement's, e.g. naming the projection and the event that
	// queued it.
	Fail func(error) error
}

// Err is the error Append or Advance returns for the statement's error.
func (s Statement) Err(err error) error {
	if s.Fail != nil {
		return s.Fail(err)
	}
	if s.Projection != "" {
		return fmt.Errorf("projection %s at %s version %d: %w", s.Projection, s.Stream, s.Version, err)
	}
	return err
}

// Exec runs the statements in order in the transaction, returning the
// first one's error that fails as its Err makes it.
func Exec(ctx context.Context, tx *sql.Tx, stmts []Statement) error {
	for _, s := range stmts {
		if _, err := tx.ExecContext(ctx, s.Query, s.Args...); err != nil {
			return s.Err(err)
		}
	}
	return nil
}

// Write is what a command appends to one stream.
type Write struct {
	Stream StreamRef
	// Expected is the stream's version the command decided on.
	Expected uint64
	Events   []NewEvent
}

// StreamVersion is a stream's version.
type StreamVersion struct {
	Stream  StreamRef
	Version uint64
}

// Outcome is what a command with an id decided.
type Outcome struct {
	Key string
	// Streams are the command's streams, in its order, with their versions
	// after it (0 for a rejection).
	Streams []StreamVersion
	// Command is the command message's full name.
	Command string
	// Position is the global position of the command's last event, or 0.
	Position uint64
	// Rejection is a binary google.rpc.Status, including its Any details.
	// It is empty when the command was accepted.
	Rejection []byte
}

var (
	// ErrVersionConflict is returned by Append when another command
	// appended to the stream first.
	ErrVersionConflict = errors.New("urdr: the stream has moved on")
	// ErrDuplicateCommand is returned by Append and Reject when the
	// command's key is already recorded.
	ErrDuplicateCommand = errors.New("urdr: the command's key is already recorded")
	// ErrUnknownPosition is returned by Reached, ReadAfter and Event when
	// no event has the position.
	ErrUnknownPosition = errors.New("urdr: no event has the position")
	// ErrDeleted is returned by Append for a stream that was deleted.
	ErrDeleted = errors.New("urdr: the stream was deleted")
	// ErrBehind is returned by Delete when a projection or reactor has not
	// passed the stream's last event.
	ErrBehind = errors.New("urdr: a projection or reactor has not passed the stream's events")
	// ErrNotSkipped is returned by Retry when the event was not skipped.
	ErrNotSkipped = errors.New("urdr: the event was not skipped")
	// ErrNotStopped is returned by Resume when the projection has not
	// stopped.
	ErrNotStopped = errors.New("urdr: the projection has not stopped")
	// ErrPaused is returned by Pause when the reactor is already paused.
	ErrPaused = errors.New("urdr: the reactor is already paused")
	// ErrNotPaused is returned by Unpause when the reactor is not paused.
	ErrNotPaused = errors.New("urdr: the reactor is not paused")
	// ErrNotFailing is returned by SkipFailed and SkipReaction when the
	// projection or reactor partition does not fail on the event.
	ErrNotFailing = errors.New("urdr: it does not fail on the event")
	// ErrNotPending is returned by CancelRequest when the request is not
	// pending.
	ErrNotPending = errors.New("urdr: the request is not pending")
	// ErrNotScheduled is returned by CancelScheduled when no command is
	// scheduled with the key.
	ErrNotScheduled = errors.New("urdr: no command is scheduled with the key")
)
