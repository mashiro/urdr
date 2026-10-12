package urdr

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"connectrpc.com/connect"
)

// Store is the contract a database adapter implements. Application code does
// not call it; it passes an adapter to New.
type Store interface {
	// Migrate creates urdr's own tables. It is safe to run concurrently and
	// repeatedly.
	Migrate(ctx context.Context) error

	// Load returns a stream's events in version order, up to and including
	// version upTo (every event when upTo is 0).
	Load(ctx context.Context, stream StreamRef, upTo uint64) ([]Record, error)

	// Append, in one transaction: reserves the command's outcome when there
	// is one (ErrDuplicateCommand when its key is already recorded and not
	// older than the retention), appends the events at the versions after
	// expected (ErrVersionConflict when the stream has moved on), passes the
	// transaction and the appended records to inline, and records the
	// outcome's version and position. It returns the appended records.
	Append(ctx context.Context, a Append, inline func(context.Context, *sql.Tx, []Record) error) ([]Record, error)

	// Reject records a rejected command's outcome (ErrDuplicateCommand when
	// its key is already recorded and not older than the retention).
	Reject(ctx context.Context, o Outcome, retention time.Duration) error

	// Outcome returns the outcome recorded for a key, ignoring one older
	// than the retention (0 keeps outcomes forever).
	Outcome(ctx context.Context, key string, retention time.Duration) (Outcome, bool, error)

	// IsUniqueViolation reports whether an error from an inline projection
	// is the database rejecting a duplicate unique value.
	IsUniqueViolation(err error) bool

	// Advance, in one transaction and exclusively for the projection: reads
	// up to limit events after the projection's position, passes them to
	// apply, and records the new position. It never passes over an event
	// whose transaction has not committed, so no event is skipped. It
	// returns how many events it read, and whether committed events are
	// held back until an older transaction ends (which Listen may not
	// announce); an error from apply is returned as is, with nothing
	// recorded.
	Advance(ctx context.Context, projection string, limit int, apply func(context.Context, *sql.Tx, []Record) error) (n int, held bool, err error)

	// Reached reports whether the projection has passed the event at the
	// position (ErrUnknownPosition when there is no such event).
	Reached(ctx context.Context, projection string, position uint64) (bool, error)

	// Listen calls wake once it is listening, and again whenever events are
	// appended or a projection advances, until ctx ends or the connection
	// fails.
	Listen(ctx context.Context, wake func()) error

	// Purge deletes outcomes older than the retention.
	Purge(ctx context.Context, retention time.Duration) error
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
}

// NewEvent is an event to append.
type NewEvent struct {
	// Case is the event union's case, e.g. "item_added", stored alongside
	// the event for reading the table by hand.
	Case string
	Data []byte
}

// Append is what a command appends.
type Append struct {
	Stream   StreamRef
	Expected uint64
	Events   []NewEvent
	// Outcome is recorded with the events when the command has a key.
	Outcome   *Outcome
	Retention time.Duration
}

// Outcome is what a command with an Idempotency-Key decided.
type Outcome struct {
	Key    string
	Stream StreamRef
	// Command is the command message's full name.
	Command  string
	Version  uint64
	Position uint64
	// Code is 0 when the command was accepted.
	Code    connect.Code
	Message string
}

var (
	// ErrVersionConflict is returned by Append when another command
	// appended to the stream first.
	ErrVersionConflict = errors.New("urdr: the stream has moved on")
	// ErrDuplicateCommand is returned by Append and Reject when the
	// command's key is already recorded.
	ErrDuplicateCommand = errors.New("urdr: the command's key is already recorded")
	// ErrUnknownPosition is returned by Reached when no event has the
	// position.
	ErrUnknownPosition = errors.New("urdr: no event has the position")
)
