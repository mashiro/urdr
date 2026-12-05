package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// requestColumns are the columns scanRequest reads, in its order.
const requestColumns = `id, kind, name, position, actor, requested_at, claimed_until, claims, finished_at, canceled, error`

// requestPending and requestExpired are whether an unfinished request is
// pending or expired at ?1, with the expiry ?2 and claims ?3.
const (
	requestPending = `(claimed_until IS NULL AND requested_at > ?1 - ?2 OR claimed_until <= ?1 AND claims < ?3)`
	requestExpired = `(claimed_until IS NULL AND requested_at <= ?1 - ?2 OR claimed_until <= ?1 AND claims >= ?3)`
)

// scanRequest reads a request, judging by the clock at whether it is
// running or expired.
func scanRequest(row interface{ Scan(...any) error }, at int64) (store.Request, error) {
	var r store.Request
	var requested int64
	var claimed, finished sql.NullInt64
	var claims int
	var canceled bool
	var failure sql.NullString
	if err := row.Scan(&r.ID, &r.Kind, &r.Name, &r.Position, &r.Actor, &requested, &claimed, &claims, &finished, &canceled, &failure); err != nil {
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
	var id uint64
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if err := s.on(tx).QueryRowContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at) VALUES (?, ?, ?, ?, ?) RETURNING id`,
			string(r.Kind), r.Name, int64(r.Position), r.Actor, now()).Scan(&id); err != nil {
			return err
		}
		s.announce(ctx, coord.NoticeRequested)
		return nil
	})
	return id, err
}

// ClaimRequests implements store.Store.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	var out []store.Request
	err := s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		names, err := json.Marshal(names)
		if err != nil {
			return err
		}
		at := now()
		rows, err := s.on(tx).QueryContext(ctx, `
			UPDATE urdr_requests SET claimed_until = ?1 + ?4, claims = claims + 1
			WHERE id IN (
				SELECT id FROM urdr_requests
				WHERE finished_at IS NULL AND name IN (SELECT value FROM json_each(?5)) AND `+requestPending+`
				ORDER BY id`+limitTo(limit)+`)
			RETURNING `+requestColumns, at, store.RequestExpiry.Microseconds(), store.RequestClaims,
			store.RequestClaim.Microseconds(), string(names))
		if err != nil {
			return err
		}
		out, err = requests(rows, at)
		return err
	})
	slices.SortFunc(out, func(a, b store.Request) int { return cmp.Compare(a.ID, b.ID) })
	return out, err
}

// ExtendRequest implements store.Store.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := s.on(tx).ExecContext(ctx, `UPDATE urdr_requests SET claimed_until = ? WHERE id = ? AND finished_at IS NULL`,
			now()+store.RequestClaim.Microseconds(), int64(id))
		return err
	})
}

// FinishRequest implements store.Store.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		// Over a cancel made while its claim had run out, since it ran
		// anyway.
		_, err := s.on(tx).ExecContext(ctx, `
			UPDATE urdr_requests SET finished_at = ?, canceled = 0, error = nullif(?, '')
			WHERE id = ? AND (finished_at IS NULL OR canceled AND claimed_until IS NOT NULL)`,
			now(), failure, int64(id))
		return err
	})
}

// CancelRequest implements store.Store.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		res, err := s.on(tx).ExecContext(ctx, `
			UPDATE urdr_requests SET finished_at = ?1, canceled = 1
			WHERE id = ?4 AND finished_at IS NULL AND `+requestPending,
			at, store.RequestExpiry.Microseconds(), store.RequestClaims, int64(id))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return store.ErrNotPending
		}
		return nil
	})
}

// Requests implements store.Store.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	limit := -1
	if f.Limit > 0 {
		limit = f.Limit
	}
	at := now()
	rows, err := s.reader(ctx).QueryContext(ctx, `
		SELECT `+requestColumns+` FROM urdr_requests
		WHERE (?4 = 0 OR id = ?4) AND (?5 = '' OR name = ?5) AND (?6 = 0 OR id < ?6)
			AND (NOT ?8 OR finished_at IS NULL AND NOT `+requestExpired+`)
		ORDER BY id DESC LIMIT ?7`, at, store.RequestExpiry.Microseconds(), store.RequestClaims,
		int64(f.ID), f.Name, int64(f.Before), limit, f.Open)
	if err != nil {
		return nil, err
	}
	return requests(rows, at)
}

// PurgeRequests implements store.Store.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	return s.inTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		at := now()
		_, err := s.on(tx).ExecContext(ctx, `
			DELETE FROM urdr_requests
			WHERE requested_at < ?1 - ?4 AND (finished_at IS NOT NULL OR `+requestExpired+`)`,
			at, store.RequestExpiry.Microseconds(), store.RequestClaims, age.Microseconds())
		return err
	})
}

// requests reads the rows as requests and closes them.
func requests(rows *sql.Rows, at int64) ([]store.Request, error) {
	defer func() { _ = rows.Close() }()
	var out []store.Request
	for rows.Next() {
		r, err := scanRequest(rows, at)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// recordDone records a request that succeeded as it was made.
func recordDone(ctx context.Context, q querier, kind store.RequestKind, name string, position uint64, actor string) error {
	at := now()
	_, err := q.ExecContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, requested_at, finished_at) VALUES (?, ?, ?, ?, ?, ?)`,
		string(kind), name, int64(position), actor, at, at)
	return err
}
