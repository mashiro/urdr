package sqlite

import (
	"context"
	"database/sql"
	"errors"

	"github.com/mashiro/urdr/store"
)

// Steps implements store.Store.
func (s *Store) Steps(ctx context.Context, reactor string, position uint64) ([]store.Step, error) {
	rows, err := s.reader(ctx).QueryContext(ctx, `SELECT name, type, data FROM urdr_steps WHERE reactor = ? AND position = ? ORDER BY name`,
		reactor, int64(position))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var steps []store.Step
	for rows.Next() {
		st := store.Step{Reactor: reactor, Position: position}
		if err := rows.Scan(&st.Name, &st.Type, &st.Data); err != nil {
			return nil, err
		}
		steps = append(steps, st)
	}
	return steps, rows.Err()
}

// RecordStep implements store.Store.
func (s *Store) RecordStep(ctx context.Context, st store.Step) (store.Step, error) {
	if st.Data == nil {
		st.Data = []byte{} // not NULL
	}
	recorded := st
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		res, err := s.on(tx).ExecContext(ctx, `INSERT INTO urdr_steps (reactor, position, name, type, data, recorded_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			st.Reactor, int64(st.Position), st.Name, st.Type, st.Data, now())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		return s.on(tx).QueryRowContext(ctx, `SELECT type, data FROM urdr_steps WHERE reactor = ? AND position = ? AND name = ?`,
			st.Reactor, int64(st.Position), st.Name).Scan(&recorded.Type, &recorded.Data)
	})
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return store.Step{}, err
	}
	return recorded, nil
}

// ForgetSteps implements store.Store.
func (s *Store) ForgetSteps(ctx context.Context, tx *sql.Tx, reactor string, position uint64) error {
	_, err := s.on(tx).ExecContext(ctx, `DELETE FROM urdr_steps WHERE reactor = ? AND position = ?`, reactor, int64(position))
	return err
}
