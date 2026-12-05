package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// requestColumns are the columns scanRequest reads, in its order, before
// the database's clock.
const requestColumns = `id, kind, name, position, actor, requested_at, claimed_until, claims, finished_at, canceled, error`

// requestPending and requestExpired are whether an unfinished request is
// pending or expired, by the database's clock.
func (s *Store) requestPending() string {
	return `(claimed_until IS NULL AND requested_at > ` + s.now() + ` - ` + expiry + ` OR claimed_until <= ` + s.now() + ` AND claims < ` + claims + `)`
}

func (s *Store) requestExpired() string {
	return `(claimed_until IS NULL AND requested_at <= ` + s.now() + ` - ` + expiry + ` OR claimed_until <= ` + s.now() + ` AND claims >= ` + claims + `)`
}

var (
	expiry = strconv.FormatInt(store.RequestExpiry.Microseconds(), 10)
	claims = strconv.Itoa(store.RequestClaims)
)

// scanRequest reads a row of requestColumns and the database's clock, by
// which a request is running or expired.
func scanRequest(row interface{ Scan(...any) error }) (store.Request, error) {
	var r store.Request
	var requested, at int64
	var claimed, finished sql.NullInt64
	var claims int
	var canceled bool
	var failure sql.NullString
	if err := row.Scan(&r.ID, &r.Kind, &r.Name, &r.Position, &r.Actor, &requested, &claimed, &claims, &finished, &canceled, &failure, &at); err != nil {
		return r, err
	}
	r.RequestedAt, r.Error = fromMicros(requested), failure.String
	if finished.Valid {
		r.FinishedAt = fromMicros(finished.Int64)
	}
	switch {
	case finished.Valid && canceled:
		r.State = store.RequestCanceled
	case finished.Valid && failure.Valid:
		r.State = store.RequestFailed
	case finished.Valid:
		r.State = store.RequestSucceeded
	case claimed.Valid && claimed.Int64 > at:
		r.State = store.RequestRunning
	case !claimed.Valid && requested <= at-store.RequestExpiry.Microseconds(), claimed.Valid && claims >= store.RequestClaims:
		r.State = store.RequestExpired
	default:
		r.State = store.RequestPending
	}
	return r, nil
}

// Request implements store.Store.
func (s *Store) Request(ctx context.Context, r store.Request) (uint64, error) {
	var id int64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		var err error
		id, _, err = s.d.Insert(ctx, tx, s.q(`INSERT INTO urdr_requests (kind, name, position, actor, requested_at) VALUES (?, ?, ?, ?, `+s.now()+`)`),
			"id", string(r.Kind), r.Name, int64(r.Position), r.Actor)
		if err != nil {
			return err
		}
		s.later(tx, coord.NoticeRequested)
		return nil
	})
	return uint64(id), err
}

// ClaimRequests implements store.Store.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	if len(names) == 0 || limit <= 0 {
		return nil, nil
	}
	var out []store.Request
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		out = nil
		rows, err := s.query(ctx, tx, `
			SELECT id FROM urdr_requests
			WHERE finished_at IS NULL AND name IN (`+placeholders(len(names))+`) AND `+s.requestPending()+`
			ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, append(anys(names), limit)...)
		if err != nil {
			return err
		}
		var ids []any
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil || len(ids) == 0 {
			return err
		}
		in := `(` + placeholders(len(ids)) + `)`
		if _, err := s.exec(ctx, tx, `UPDATE urdr_requests SET claimed_until = `+s.now()+` + ?, claims = claims + 1 WHERE id IN `+in,
			append([]any{store.RequestClaim.Microseconds()}, ids...)...); err != nil {
			return err
		}
		rows, err = s.query(ctx, tx, `SELECT `+requestColumns+`, `+s.now()+` FROM urdr_requests WHERE id IN `+in+` ORDER BY id`, ids...)
		if err != nil {
			return err
		}
		out, err = requests(rows)
		return err
	})
	return out, err
}

// ExtendRequest implements store.Store.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	_, err := s.exec(ctx, s.db, `UPDATE urdr_requests SET claimed_until = `+s.now()+` + ? WHERE id = ? AND finished_at IS NULL`,
		store.RequestClaim.Microseconds(), int64(id))
	return err
}

// FinishRequest implements store.Store.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	var reason sql.NullString
	if failure != "" {
		reason = sql.NullString{String: failure, Valid: true}
	}
	// Over a cancel made while its claim had run out, since it ran anyway.
	_, err := s.exec(ctx, s.db, `
		UPDATE urdr_requests SET finished_at = `+s.now()+`, canceled = FALSE, error = ?
		WHERE id = ? AND (finished_at IS NULL OR canceled AND claimed_until IS NOT NULL)`, reason, int64(id))
	return err
}

// CancelRequest implements store.Store.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	n, err := s.exec(ctx, s.db, `
		UPDATE urdr_requests SET finished_at = `+s.now()+`, canceled = TRUE
		WHERE id = ? AND finished_at IS NULL AND `+s.requestPending(), int64(id))
	if err != nil {
		return err
	}
	if n == 0 {
		return store.ErrNotPending
	}
	return nil
}

// Requests implements store.Store.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	q := `SELECT ` + requestColumns + `, ` + s.now() + ` FROM urdr_requests WHERE 1 = 1`
	var args []any
	if f.ID != 0 {
		q += ` AND id = ?`
		args = append(args, int64(f.ID))
	}
	if f.Name != "" {
		q += ` AND name = ?`
		args = append(args, f.Name)
	}
	if f.Before != 0 {
		q += ` AND id < ?`
		args = append(args, int64(f.Before))
	}
	if f.Open {
		q += ` AND finished_at IS NULL AND NOT ` + s.requestExpired()
	}
	q += ` ORDER BY id DESC`
	if f.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, f.Limit)
	}
	rows, err := s.query(ctx, s.db, q, args...)
	if err != nil {
		return nil, err
	}
	return requests(rows)
}

// PurgeRequests implements store.Store.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	_, err := s.exec(ctx, s.db, `
		DELETE FROM urdr_requests
		WHERE requested_at < `+s.now()+` - ? AND (finished_at IS NOT NULL OR `+s.requestExpired()+`)`, age.Microseconds())
	return err
}

// requests reads the rows as requests and closes them.
func requests(rows *sql.Rows) ([]store.Request, error) {
	defer func() { _ = rows.Close() }()
	var out []store.Request
	for rows.Next() {
		r, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// recordDone records a request that succeeded as it was made.
func (s *Store) recordDone(ctx context.Context, tx *sql.Tx, kind store.RequestKind, name string, position uint64, actor string) error {
	_, err := s.exec(ctx, tx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at, finished_at) VALUES (?, ?, ?, ?, `+s.now()+`, `+s.now()+`)`,
		string(kind), name, int64(position), actor)
	return err
}
