package postgres

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

// requestColumns are the columns scanRequest reads, in its order: whether
// a request is running or expired is judged by the database's clock.
var requestColumns = `id, kind, name, position, actor, requested_at, finished_at, canceled, error,
	coalesce(claimed_until > now(), false),
	` + requestExpired

// requestPending and requestExpired are whether an unfinished request is
// pending or expired, by the database's clock.
var (
	expirySQL      = strconv.FormatInt(store.RequestExpiry.Microseconds(), 10) + ` * interval '1 microsecond'`
	claimsSQL      = strconv.Itoa(store.RequestClaims)
	requestPending = `(claimed_until IS NULL AND requested_at > now() - ` + expirySQL + ` OR claimed_until <= now() AND claims < ` + claimsSQL + `)`
	requestExpired = `(claimed_until IS NULL AND requested_at <= now() - ` + expirySQL + ` OR claimed_until <= now() AND claims >= ` + claimsSQL + `)`
)

func scanRequest(row interface{ Scan(...any) error }) (store.Request, error) {
	var r store.Request
	var finished sql.NullTime
	var failure sql.NullString
	var canceled, running, expired bool
	if err := row.Scan(&r.ID, &r.Kind, &r.Name, &r.Position, &r.Actor, &r.RequestedAt, &finished, &canceled, &failure, &running, &expired); err != nil {
		return r, err
	}
	r.FinishedAt, r.Error = finished.Time, failure.String
	r.State = requestState(finished.Valid, canceled, failure.Valid, running, expired)
	return r, nil
}

// requestState is the state of a request that finished (and was canceled,
// or failed) or not, and is running or expired.
func requestState(finished, canceled, failed, running, expired bool) store.RequestState {
	switch {
	case finished && canceled:
		return store.RequestCanceled
	case finished && failed:
		return store.RequestFailed
	case finished:
		return store.RequestSucceeded
	case running:
		return store.RequestRunning
	case expired:
		return store.RequestExpired
	default:
		return store.RequestPending
	}
}

// Request implements store.Store.
func (s *Store) Request(ctx context.Context, r store.Request) (uint64, error) {
	var id uint64
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := tx.QueryRowContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor) VALUES ($1, $2, $3, $4) RETURNING id`,
			string(r.Kind), r.Name, int64(r.Position), r.Actor).Scan(&id); err != nil {
			return err
		}
		return s.later(ctx, tx, coord.NoticeRequested)
	})
	return id, err
}

// ClaimRequests implements store.Store.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH pending AS (
			SELECT id AS pending_id FROM urdr_requests
			WHERE finished_at IS NULL AND name = ANY ($1::text[]) AND `+requestPending+`
			ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED
		)
		UPDATE urdr_requests r SET claimed_until = now() + $3 * interval '1 microsecond', claims = claims + 1
		FROM pending WHERE r.id = pending.pending_id
		RETURNING `+requestColumns, names, limit, store.RequestClaim.Microseconds())
	if err != nil {
		return nil, err
	}
	return requests(rows)
}

// ExtendRequest implements store.Store.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	_, err := s.db.ExecContext(ctx, `UPDATE urdr_requests SET claimed_until = now() + $2 * interval '1 microsecond' WHERE id = $1 AND finished_at IS NULL`,
		int64(id), store.RequestClaim.Microseconds())
	return err
}

// FinishRequest implements store.Store.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	// Over a cancel made while its claim had run out, since it ran anyway.
	_, err := s.db.ExecContext(ctx, `
		UPDATE urdr_requests SET finished_at = now(), canceled = false, error = nullif($2, '')
		WHERE id = $1 AND (finished_at IS NULL OR canceled AND claimed_until IS NOT NULL)`,
		int64(id), failure)
	return err
}

// CancelRequest implements store.Store.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE urdr_requests SET finished_at = now(), canceled = true
		WHERE id = $1 AND finished_at IS NULL AND `+requestPending, int64(id))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return store.ErrNotPending
	}
	return nil
}

// Requests implements store.Store.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	limit := sql.NullInt64{Int64: int64(f.Limit), Valid: f.Limit > 0}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+requestColumns+` FROM urdr_requests
		WHERE ($1::bigint = 0 OR id = $1::bigint) AND ($2 = '' OR name = $2) AND ($3::bigint = 0 OR id < $3::bigint)
			AND (NOT $5 OR finished_at IS NULL AND NOT `+requestExpired+`)
		ORDER BY id DESC LIMIT $4`, int64(f.ID), f.Name, int64(f.Before), limit, f.Open)
	if err != nil {
		return nil, err
	}
	return requests(rows)
}

// PurgeRequests implements store.Store.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	_, err := s.db.ExecContext(ctx, `
		DELETE FROM urdr_requests
		WHERE requested_at < now() - $1 * interval '1 microsecond'
			AND (finished_at IS NOT NULL OR `+requestExpired+`)`, age.Microseconds())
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
func recordDone(ctx context.Context, tx *sql.Tx, kind store.RequestKind, name string, position uint64, actor string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO urdr_requests (kind, name, position, actor, finished_at) VALUES ($1, $2, $3, $4, now())`,
		string(kind), name, int64(position), actor)
	return err
}
