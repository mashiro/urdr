package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/mashiro/urdr/store"
)

// Steps implements store.Store.
func (s *Store) Steps(ctx context.Context, reactor string, position uint64) ([]store.Step, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name, type, data FROM urdr_steps WHERE reactor = $1 AND position = $2 ORDER BY name COLLATE "C"`,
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

// RecordStep implements store.Store. The insert is the one statement of
// a step that no other process recorded; the one recorded is read only
// when there is one.
func (s *Store) RecordStep(ctx context.Context, st store.Step) (store.Step, error) {
	if st.Data == nil {
		st.Data = []byte{} // not NULL
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO urdr_steps (reactor, position, name, type, data) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
		st.Reactor, int64(st.Position), st.Name, st.Type, st.Data)
	if err != nil {
		return store.Step{}, err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return st, err
	}
	first := st
	err = s.db.QueryRowContext(ctx, `SELECT type, data FROM urdr_steps WHERE reactor = $1 AND position = $2 AND name = $3`,
		st.Reactor, int64(st.Position), st.Name).Scan(&first.Type, &first.Data)
	if errors.Is(err, sql.ErrNoRows) {
		// Forgotten meanwhile: the reaction that recorded it succeeded.
		return st, nil
	}
	return first, err
}

// ForgetSteps implements store.Store.
func (s *Store) ForgetSteps(ctx context.Context, tx *sql.Tx, reactor string, position uint64) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM urdr_steps WHERE reactor = $1 AND position = $2`, reactor, int64(position))
	return err
}
