package postgres

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// TestDatabase exposes SQL primitives only to the adapter tests.
type TestDatabase = database

// These name what the SQL primitives take and return.
type (
	Append                = appendRequest
	StreamAppend          = streamAppend
	Outcome               = outcome
	StreamVersion         = streamVersion
	DuplicateCommandError = duplicateCommandError
)

var (
	ErrVersionConflict  = errVersionConflict
	ErrDuplicateCommand = errDuplicateCommand
	ErrDeleted          = errDeleted
)

func NewTestDatabase(pool *pgxpool.Pool, opts ...Option) *TestDatabase {
	return newStore(pool, newOptions(opts))
}

func (s *database) TestPool() *pgxpool.Pool                { return s.pool }
func (s *database) TestShard(stream store.StreamRef) int16 { return s.shard(stream) }
func (s *database) TestSource() string                     { return s.bound.Load().source }

// DuplicateOutcome reads the outcome of a command after its append failed with
// duplicate.
func DuplicateOutcome(ctx context.Context, opened urdr.Cell, duplicate error, stream store.StreamRef, id string) (Outcome, error) {
	return opened.(*cell).duplicateOutcome(ctx, duplicate, decisionKey(stream, id, false), false)
}

// HoldOutcome reads the outcome of a command and keeps it for the prepared
// request r, with a call of between in the meantime.
func HoldOutcome(ctx context.Context, opened urdr.Cell, stream store.StreamRef, r *v.LookupDecisionRequest, between func()) error {
	c := opened.(*cell)
	o, found, err := c.db.Outcome(ctx, decisionKey(stream, r.GetCommandId(), false))
	if err != nil || !found {
		return cmp.Or(err, errors.New("no outcome"))
	}
	between()
	return c.hold(ctx, o, r)
}

// NextSweep returns when a poll of the Cell asks the database again for released
// claims, and lets the next one do so.
func NextSweep(opened urdr.Cell) time.Time {
	return time.Unix(0, opened.(*cell).nextSweep.Swap(0))
}

// DropTestClaims drops a page of claims like the end of a contract change.
func DropTestClaims(ctx context.Context, c urdr.Cell, namespace string) error {
	_, err := c.(*cell).emission.DropClaims(ctx, namespace)
	return err
}

// OwnerGroup asks for the owner of required processing like a contract change.
func OwnerGroup(ctx context.Context, c urdr.Cell, name string) (g *v.GroupContract, err error) {
	err = c.(*cell).emission.Update(ctx, func(tx emission.Tx) error {
		g, err = tx.Group(name)
		return err
	})
	return g, err
}

// PurgeOutcomes removes expired outcomes, except those of effects, and returns how many.
func PurgeOutcomes(ctx context.Context, c urdr.Cell) (int, error) {
	return c.(*cell).db.purgeOutcomes(ctx)
}

// PurgeEffects removes expired outcomes of effects and returns how many it looked at.
func PurgeEffects(ctx context.Context, c urdr.Cell) (int, error) {
	return c.(*cell).db.purgeEffects(ctx)
}

// NewClockedCell opens a cell on pool whose process reads the time with now.
func NewClockedCell(ctx context.Context, pool *pgxpool.Pool, now func() time.Time) (urdr.Cell, error) {
	db := newStore(pool, newOptions(nil))
	db.now = now
	return bindCell(ctx, db)
}

// LimitLanes holds the lanes of a group or opens them again, like the steps of an
// operation.
func LimitLanes(ctx context.Context, c urdr.Cell, name string, hold bool) error {
	return c.(*cell).emission.Update(ctx, func(tx emission.Tx) error {
		if hold {
			return tx.Hold([]string{name})
		}
		return tx.Open([]string{name})
	})
}
