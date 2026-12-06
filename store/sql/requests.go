package sql

import (
	"cmp"
	"context"
	"database/sql"
	"slices"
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

// claimPage is how many pending requests a claim reads at a time, and
// claimWait for how long it looks again at the ones other sessions have
// locked.
const (
	claimPage = 16
	claimWait = time.Second
)

// ClaimRequests implements store.Store.
//
// It reads the pending requests without locking them, then locks the
// rows it read by their keys, skipping the ones another session has
// locked, and claims those that are still pending. Read in one locking
// statement, a database that locks every row such a statement looks at
// for as long as it looks (InnoDB, also at READ COMMITTED and also the
// rows that do not match, urdr_requests having no index on the names)
// would have a claim wait for, or skip, rows that are not its own: a
// request another transaction is making, or one a session that went
// away keeps locked.
//
// A row that was skipped is looked at again for claimWait: a purge
// locks a pending request for a moment without taking it, and a claim
// that gave up at once would leave the request until something woke the
// process again. After that the row is another process's claim, or
// locked by a session that went away, and the next claim finds it.
// No statement here waits for a lock, so claims do not deadlock.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	if len(names) == 0 || limit <= 0 {
		return nil, nil
	}
	var out []store.Request
	until := time.Now().Add(claimWait)
	for pause := 2 * time.Millisecond; ; pause = min(2*pause, 50*time.Millisecond) {
		claimed, skipped, err := s.claimPending(ctx, names, limit-len(out))
		out = append(out, claimed...)
		if err == nil && skipped && len(out) < limit && time.Now().Before(until) {
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-time.After(pause):
				continue
			}
		}
		if len(out) > 0 {
			// What was claimed is the caller's; a failure after it shows
			// at the next claim.
			slices.SortFunc(out, func(a, b store.Request) int { return cmp.Compare(a.ID, b.ID) })
			return out, nil
		}
		return nil, err
	}
}

// claimPending goes once over the pending requests for the names, oldest
// first, and claims up to limit of those no other session has locked. It
// reports whether it left one it had read as pending, so that there may
// be more to claim once that row is free: locked, or no longer pending.
func (s *Store) claimPending(ctx context.Context, names []string, limit int) (out []store.Request, skipped bool, err error) {
	pending := `finished_at IS NULL AND ` + s.requestPending()
	for after := int64(0); len(out) < limit; {
		rows, err := s.query(ctx, s.db, `
			SELECT id FROM urdr_requests
			WHERE id > ? AND name IN (`+placeholders(len(names))+`) AND `+pending+`
			ORDER BY id LIMIT ?`, append(append([]any{after}, anys(names)...), claimPage)...)
		if err != nil {
			return out, skipped, err
		}
		ids, err := requestIDs(rows)
		if err != nil || len(ids) == 0 {
			return out, skipped, err
		}
		in := `(` + placeholders(len(ids)) + `)`
		var claimed []store.Request
		err = s.inTx(ctx, func(tx *sql.Tx) error {
			claimed = nil
			// The database looks at each row again once it is locked, so
			// one another process claimed meanwhile is left out, and the
			// limit counts only the rows locked.
			rows, err := s.query(ctx, tx, `
				SELECT id FROM urdr_requests WHERE id IN `+in+` AND `+pending+`
				ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED`, append(slices.Clone(ids), limit-len(out))...)
			if err != nil {
				return err
			}
			locked, err := requestIDs(rows)
			if err != nil || len(locked) == 0 {
				return err
			}
			in := `(` + placeholders(len(locked)) + `)`
			if _, err := s.exec(ctx, tx, `UPDATE urdr_requests SET claimed_until = `+s.now()+` + ?, claims = claims + 1 WHERE id IN `+in,
				append([]any{store.RequestClaim.Microseconds()}, locked...)...); err != nil {
				return err
			}
			rows, err = s.query(ctx, tx, `SELECT `+requestColumns+`, `+s.now()+` FROM urdr_requests WHERE id IN `+in+` ORDER BY id`, locked...)
			if err != nil {
				return err
			}
			claimed, err = requests(rows)
			return err
		})
		if err != nil {
			return out, skipped, err
		}
		out = append(out, claimed...)
		if len(claimed) < len(ids) && len(out) < limit {
			skipped = true
		}
		if len(ids) < claimPage {
			break
		}
		after = ids[len(ids)-1].(int64)
	}
	return out, skipped, nil
}

// requestIDs reads the rows' ids, as arguments of a statement, and
// closes the rows.
func requestIDs(rows *sql.Rows) ([]any, error) {
	defer func() { _ = rows.Close() }()
	var ids []any
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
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
