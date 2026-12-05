package sqlite

import (
	"context"
	"slices"

	"github.com/mashiro/urdr/store"
)

// ReadAfter implements store.Store.
func (s *Store) ReadAfter(ctx context.Context, position uint64, limit int) ([]store.Record, bool, error) {
	if position > 0 {
		last, err := lastPosition(ctx, s.reader(ctx))
		if err != nil {
			return nil, false, err
		}
		if position > last {
			return nil, false, store.ErrUnknownPosition
		}
	}
	records, err := queryRecords(ctx, s.reader(ctx), 0, `SELECT `+recordColumns+` FROM urdr_events WHERE position > ? ORDER BY position`+limitTo(limit),
		int64(position))
	return records, false, err
}

// ReadLatest implements store.Store.
func (s *Store) ReadLatest(ctx context.Context, limit int) ([]store.Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	// The limit is applied while reading, as Load's is.
	records, err := queryRecords(ctx, s.reader(ctx), limit, `SELECT `+recordColumns+` FROM urdr_events ORDER BY position DESC`)
	slices.Reverse(records)
	return records, err
}
