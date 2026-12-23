package urdr

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"
)

// Receipts remembers which events a read model has taken. The application
// implements it for the database that holds the model. Tx is the transaction
// type of that database's driver. receipts/postgres implements it for pgx.
//
// Each read model needs receipts of its own, kept as long as the model. A model
// that shares them misses the events the other has taken, and an event whose
// receipt was deleted counts again.
type Receipts[Tx any] interface {
	// Transact runs fn in one transaction. It commits when fn returns nil and
	// otherwise rolls back and returns an error that wraps fn's. It may run fn
	// again after a conflict.
	Transact(ctx context.Context, fn func(tx Tx) error) error

	// Take records the positions in tx and returns those that had no receipt,
	// exactly as given. Compare them byte for byte: they can differ in case
	// alone. When two transactions take one position, only one may commit it as new.
	Take(ctx context.Context, tx Tx, positions []string) ([]string, error)
}

// ApplyOnce returns a handler for ObserveBatch and Stream.ReplayBatch that
// passes apply only the events without a receipt, in their order. The receipts
// commit with what apply writes through tx, or neither does. It does not call
// apply when no events are left.
//
// Apply can run again after an error, and after it returned nil when the
// transaction conflicts, so it must write through tx only. Different shards can
// call it concurrently.
//
// A replay into the same model adds only the events it lacks. To build the
// model again from nothing, start with empty receipts too.
func ApplyOnce[E proto.Message, Tx any](
	receipts Receipts[Tx],
	apply func(ctx context.Context, tx Tx, batch []Delivery[E]) error,
) func(context.Context, []Delivery[E]) error {
	if receipts == nil || apply == nil {
		panic("urdr: ApplyOnce needs receipts and a handler")
	}
	return func(ctx context.Context, batch []Delivery[E]) error {
		if len(batch) == 0 {
			return nil
		}
		events := make([]Delivery[E], 0, len(batch))
		positions := make([]string, 0, len(batch))
		seen := make(map[string]bool, len(batch))
		for _, d := range batch {
			if d.Position == "" {
				return errors.New("urdr: ApplyOnce got an event without a position")
			}
			if !seen[d.Position] {
				seen[d.Position] = true
				events = append(events, d)
				positions = append(positions, d.Position)
			}
		}
		return receipts.Transact(ctx, func(tx Tx) error {
			taken, err := receipts.Take(ctx, tx, positions)
			if err != nil {
				return err
			}
			isNew := make(map[string]bool, len(taken))
			for _, p := range taken {
				isNew[p] = true
			}
			fresh := make([]Delivery[E], 0, len(taken))
			for _, d := range events {
				if isNew[d.Position] {
					fresh = append(fresh, d)
				}
			}
			if len(fresh) != len(isNew) {
				return errors.New("urdr: Take returned positions it was not given")
			}
			if len(fresh) == 0 {
				return nil
			}
			return apply(ctx, tx, fresh)
		})
	}
}
