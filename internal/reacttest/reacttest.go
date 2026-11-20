// Package reacttest lets urdrtest run a reactor's reaction to one event
// without a database: urdr sets React when it is loaded.
package reacttest

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// Sent is a command a reaction sent: its message's full name and data.
type Sent struct {
	Command string
	Data    []byte
}

// Timer is a reaction's last change to one of the reactor's timers: the
// application's id for it, its command's full name, and the command and
// when it is due, or Canceled.
type Timer struct {
	ID       string
	Command  string
	Due      time.Time
	Data     []byte
	Canceled bool
}

// Result is what a reaction did: the commands it sent (even when it then
// failed), its timer changes and what it gave up on (only when it did not
// fail), and its error.
type Result struct {
	Sent    []Sent
	Timers  []Timer
	Skipped string
	Err     error
}

// ErrNoHandler is React's error when the reactor has no handler for the
// stream's events.
var ErrNoHandler = errors.New("no handler")

// React runs the reactor's (a *urdr.Reactor) handlers of the stream's (a
// *urdr.Stream) type on the record, whose stream type it sets. The
// commands they send are recorded instead of run: those whose full name
// rejections holds are rejected with its code, and the others accepted.
var React func(ctx context.Context, reactor, stream any, rec store.Record, rejections map[string]connect.Code) Result
