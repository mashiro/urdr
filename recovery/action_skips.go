package recovery

import (
	"context"
	"crypto/sha256"
	"fmt"
	"unicode/utf8"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

// ActionSkip identifies exactly which handlers must not send for one event.
// Group is the owner at the time of the decision. Processing IDs survive a move.
type ActionSkip struct {
	Source, Epoch, Operation, Group, Position, Actor string
	Processing                                       []string
}

// ActionSkipLedger records the intent before the Cell marks an event skipped,
// then records confirmation after the Cell commits. Keep it outside all backups.
// An intent alone stops recovery until an operator determines the outcome.
// For each write or visit, verify the supplied ledger ID against the
// opened storage before using it, even if a scan would be empty.
type ActionSkipLedger interface {
	// Identity names this ledger for good. An empty replacement has another one.
	Identity(context.Context) (string, error)
	PrepareActionSkip(context.Context, string, ActionSkip) error
	FinishActionSkip(context.Context, string, ActionSkip) error
	VisitActionSkips(context.Context, string, func(ActionSkip, bool) error) error
}

func (s ActionSkip) key() string {
	return fmt.Sprintf("action-skip-%x", sha256.Sum256([]byte(s.Operation)))
}

func (s ActionSkip) validate() error {
	if !store.ValidEpoch(s.Epoch) || len(s.Processing) == 0 || !utf8.ValidString(s.Actor) {
		return connect.NewError(connect.CodeInvalidArgument, "invalid Action skip")
	}
	for _, v := range []string{s.Source, s.Operation, s.Group, s.Position} {
		if v == "" || !utf8.ValidString(v) {
			return connect.NewError(connect.CodeInvalidArgument, "missing Action skip identity")
		}
	}
	seen := make(map[string]bool)
	for _, id := range s.Processing {
		if id == "" || !utf8.ValidString(id) || seen[id] {
			return connect.NewError(connect.CodeInvalidArgument, "invalid processing ID in an Action skip")
		}
		seen[id] = true
	}
	return nil
}

// PrepareActionSkip reserves a stable operation ID for the entire event.
func (d SkipDirectory) PrepareActionSkip(ctx context.Context, ledger string, s ActionSkip) error {
	return writeSkip(ctx, d, ledger, s, Preparing)
}

// FinishActionSkip records a committed skip, including an automatic give-up.
func (d SkipDirectory) FinishActionSkip(ctx context.Context, ledger string, s ActionSkip) error {
	return writeSkip(ctx, d, ledger, s, Omitted)
}

// VisitActionSkips calls visit with each request and whether the Cell decision
// is confirmed. Fence writers before scanning for recovery.
func (d SkipDirectory) VisitActionSkips(ctx context.Context, ledger string, visit func(ActionSkip, bool) error) error {
	return visitSkips(ctx, d, ledger, "action-skip-", func(s ActionSkip, result SkipResult) error {
		if result != Preparing && result != Omitted {
			return invalidSkip()
		}
		return visit(s, result == Omitted)
	})
}
