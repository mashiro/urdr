package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"

	"github.com/mashiro/urdr/store"
)

// TimerRecord identifies one scheduled command. It never changes.
type TimerRecord struct {
	// Source and Epoch are those of the Cell that schedules the command.
	Source, Epoch string
	// Operation is the ID under which the command runs. No other schedule has
	// it, also not one of a later epoch.
	Operation string
	// Kind is "reactor", "action" or "direct". Owner is the name of the Reactor
	// or the processing ID of the Action, and empty for a direct reservation.
	Kind, Owner string
	// Command is the full name of the command message, and Name what the
	// application calls the timer.
	Command, Name string
	// Origin is the position of the event that scheduled the command, or the ID
	// of the reservation.
	Origin string
}

// TimerStep is what a TimerFact says about a scheduled command.
type TimerStep string

const (
	// TimerBooked means that the Cell accepted a direct reservation. The fact
	// holds the request, so that an operator can carry the reservation over
	// when a restore removes it.
	TimerBooked TimerStep = "booked"
	// TimerCanceled means that a cancellation, a replacement or a decision to
	// give up was requested. It is recorded before the Cell commits it.
	TimerCanceled TimerStep = "canceled"
	// TimerFired means that an attempt may run the command from now on. No
	// attempt begins before this fact is recorded.
	TimerFired TimerStep = "fired"
	// TimerRebooked means that Successor replaced the command after a restore.
	TimerRebooked TimerStep = "rebooked"
	// TimerDecided means that the command was accepted, rejected or can never
	// run.
	TimerDecided TimerStep = "decided"
)

// TimerFact is one step in the life of a scheduled command.
type TimerFact struct {
	Step TimerStep
	// Request is set for TimerBooked.
	Request []byte `json:",omitempty"`
	// Successor is the operation that TimerRebooked names.
	Successor string `json:",omitempty"`
}

// TimerHistory is what a ledger knows about one scheduled command.
type TimerHistory struct {
	TimerRecord
	Request                  []byte
	Canceled, Fired, Decided bool
	Successor                string
}

// TimerLedger keeps the evidence about scheduled commands, outside of every
// backup of the Cell. After a restore it tells what the Cell has forgotten.
//
// A write returns after it is durable. Repeating it with the same arguments
// succeeds. When an answer is uncertain, urdr repeats the write before it goes
// on. Records are never changed or removed, and the ledger is never restored to
// an earlier state: a ledger that lost a TimerFired could let a command run
// twice.
type TimerLedger interface {
	// Identity returns the permanent ID of this ledger. The Cell stores it and
	// refuses changes of timers that are recorded in another one.
	Identity(ctx context.Context) (string, error)
	// ReserveTimer records that a command is about to be scheduled. Another
	// record of the same operation is AlreadyExists.
	ReserveTimer(ctx context.Context, r TimerRecord) error
	// RecordTimer adds a fact about a reserved command. Facts of one step do
	// not differ, and TimerFired and TimerRebooked exclude each other: the
	// second one is AlreadyExists. Without the record it is FailedPrecondition.
	RecordTimer(ctx context.Context, source, operation string, f TimerFact) error
	// Timer returns nil for a command that was never reserved.
	Timer(ctx context.Context, source, operation string) (*TimerHistory, error)
	// VisitTimers visits every command once. A damaged record is DataLoss.
	VisitTimers(ctx context.Context, visit func(TimerHistory) error) error
}

// TimerDirectory is a TimerLedger in an existing private directory outside the
// backup set. All processes of the application need the same filesystem, with
// atomic hard links and durable sync of files and directories. It keeps a few
// small files per scheduled command, for good. Implement TimerLedger over
// replicated storage when that is too many, or when one directory is not
// available enough: no timer changes or fires without its ledger.
type TimerDirectory string

// ledgerKey names the file with the identity of the ledger.
const ledgerKey = "ledger"

// timerFiles names the file of each fact. The first two share one, so that only
// one of them can be recorded.
var timerFiles = map[TimerStep]string{
	TimerFired:    ".end",
	TimerRebooked: ".end",
	TimerBooked:   ".booked",
	TimerCanceled: ".canceled",
	TimerDecided:  ".decided",
}

type timerEntry struct {
	Record TimerRecord
	Fact   TimerFact
}

func timerKey(source, operation string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d/%s%s", len(source), source, operation)
	return fmt.Sprintf("timer-%x", h.Sum(nil))
}

func (r TimerRecord) validate() error {
	for _, value := range []string{r.Source, r.Operation, r.Kind, r.Command, r.Name, r.Origin} {
		if value == "" || !utf8.ValidString(value) {
			return connect.NewError(connect.CodeInvalidArgument, "missing or invalid identity of a scheduled command")
		}
	}
	if !store.ValidEpoch(r.Epoch) || !utf8.ValidString(r.Owner) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid epoch or owner of a scheduled command")
	}
	return nil
}

func (f TimerFact) validate() error {
	if timerFiles[f.Step] == "" || (f.Step == TimerRebooked) != (f.Successor != "") || (f.Step == TimerBooked) != (len(f.Request) > 0) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid fact about a scheduled command")
	}
	return nil
}

// Identity creates the ID with the first call.
func (d TimerDirectory) Identity(ctx context.Context) (id string, err error) {
	err = d.with(ctx, func(root *os.Root) error {
		if found, err := readTimerFile(root, ledgerKey, &id); found || err != nil {
			return err
		}
		if err := writeTimerFile(root, ledgerKey, uuid.NewString()); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		_, err := readTimerFile(root, ledgerKey, &id)
		return err
	})
	if err == nil && id == "" {
		err = damagedTimer()
	}
	return id, err
}

// ReserveTimer implements TimerLedger.
func (d TimerDirectory) ReserveTimer(ctx context.Context, r TimerRecord) error {
	if err := r.validate(); err != nil {
		return err
	}
	return d.with(ctx, func(root *os.Root) error {
		return putTimer(root, timerKey(r.Source, r.Operation), timerEntry{Record: r})
	})
}

// RecordTimer implements TimerLedger.
func (d TimerDirectory) RecordTimer(ctx context.Context, source, operation string, f TimerFact) error {
	if err := f.validate(); err != nil {
		return err
	}
	return d.with(ctx, func(root *os.Root) error {
		key := timerKey(source, operation)
		var e timerEntry
		found, err := readTimerFile(root, key, &e)
		if err != nil {
			return err
		}
		if !found {
			return connect.NewError(connect.CodeFailedPrecondition, "the ledger has no record of the scheduled command")
		}
		return putTimer(root, key+timerFiles[f.Step], timerEntry{Record: e.Record, Fact: f})
	})
}

// Timer implements TimerLedger.
func (d TimerDirectory) Timer(ctx context.Context, source, operation string) (h *TimerHistory, err error) {
	err = d.with(ctx, func(root *os.Root) error {
		h, err = readTimer(root, timerKey(source, operation))
		return err
	})
	return h, err
}

// VisitTimers implements TimerLedger. A command that is scheduled during the
// scan can be missing.
func (d TimerDirectory) VisitTimers(ctx context.Context, visit func(TimerHistory) error) error {
	return d.with(ctx, func(root *os.Root) error {
		entries, err := fs.ReadDir(root.FS(), ".")
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			key, _, fact := strings.Cut(entry.Name(), ".")
			if !strings.HasPrefix(key, "timer-") {
				continue
			}
			if fact {
				// The scan reads it with its record, which has to be there.
				if _, err := root.Stat(key); errors.Is(err, fs.ErrNotExist) {
					return damagedTimer()
				} else if err != nil {
					return err
				}
				continue
			}
			h, err := readTimer(root, key)
			if err != nil {
				return err
			}
			if h == nil {
				return damagedTimer()
			}
			if err := visit(*h); err != nil {
				return err
			}
		}
		return nil
	})
}

func (d TimerDirectory) with(ctx context.Context, use func(*os.Root) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(string(d)) {
		return connect.NewError(connect.CodeInvalidArgument, "need an absolute directory for the timer ledger")
	}
	root, err := os.OpenRoot(string(d))
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return use(root)
}

func damagedTimer() error {
	return connect.NewError(connect.CodeDataLoss, "damaged entry in the timer ledger")
}

func readTimer(root *os.Root, key string) (*TimerHistory, error) {
	var e timerEntry
	found, err := readTimerFile(root, key, &e)
	if err != nil || !found {
		return nil, err
	}
	if e.Record.validate() != nil || timerKey(e.Record.Source, e.Record.Operation) != key || e.Fact.Step != "" {
		return nil, damagedTimer()
	}
	h := &TimerHistory{TimerRecord: e.Record}
	for _, step := range []TimerStep{TimerBooked, TimerCanceled, TimerFired, TimerDecided} {
		var e timerEntry
		found, err := readTimerFile(root, key+timerFiles[step], &e)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if e.Record != h.TimerRecord || e.Fact.validate() != nil || timerFiles[e.Fact.Step] != timerFiles[step] {
			return nil, damagedTimer()
		}
		switch e.Fact.Step {
		case TimerBooked:
			h.Request = e.Fact.Request
		case TimerCanceled:
			h.Canceled = true
		case TimerFired:
			h.Fired = true
		case TimerRebooked:
			h.Successor = e.Fact.Successor
		case TimerDecided:
			h.Decided = true
		}
	}
	return h, nil
}

// putTimer writes an entry once. An equal one that is there already is durable
// when the call returns.
func putTimer(root *os.Root, key string, e timerEntry) error {
	err := writeTimerFile(root, key, e)
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	var old timerEntry
	if found, err := readTimerFile(root, key, &old); err != nil {
		return err
	} else if !found {
		return damagedTimer()
	}
	if old.Record != e.Record || old.Fact.Step != e.Fact.Step || old.Fact.Successor != e.Fact.Successor || !bytes.Equal(old.Fact.Request, e.Fact.Request) {
		return connect.NewError(connect.CodeAlreadyExists, "the timer ledger already has something else about the scheduled command")
	}
	return nil
}

// writeTimerFile publishes a complete file in one step and syncs the directory,
// also when the file is there already. A crash can leave a temporary file, which
// readers ignore.
func writeTimerFile(root *os.Root, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	temp := ".pending-" + uuid.NewString()
	f, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() { _ = root.Remove(temp) }()
	if _, err = f.Write(append(sum[:], data...)); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	linked := root.Link(temp, key)
	if linked != nil && !errors.Is(linked, fs.ErrExist) {
		return linked
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if err := dir.Sync(); err != nil {
		return err
	}
	return linked
}

func readTimerFile(root *os.Root, key string, value any) (bool, error) {
	b, err := root.ReadFile(key)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if len(b) <= sha256.Size {
		return false, damagedTimer()
	}
	sum := sha256.Sum256(b[sha256.Size:])
	if !bytes.Equal(sum[:], b[:sha256.Size]) || json.Unmarshal(b[sha256.Size:], value) != nil {
		return false, damagedTimer()
	}
	return true, nil
}
