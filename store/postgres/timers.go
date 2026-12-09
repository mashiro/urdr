package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
)

const scheduleClaimDuration = time.Minute

// Schedule records a command to run when due; an already-scheduled key keeps
// its first schedule.
func (s *Store) Schedule(ctx context.Context, sc store.Scheduled) error {
	var inserted bool
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		inserted = false
		tag, err := tx.Exec(ctx, `
			INSERT INTO urdr_schedule
				(key, timer, command, data, due_at, next_at, trace_parent,
				 caused_by, correlation_id, actor)
			VALUES ($1, $2, $3, $4, $5, $5, $6, $7, $8, $9)
			ON CONFLICT (key) DO NOTHING`,
			sc.Key, sc.Timer, sc.Command, sc.Data, sc.Due.UTC(),
			sc.TraceContext, sc.Origin.CausedBy.String(), sc.Origin.CorrelationID, sc.Origin.Actor,
		)
		if err != nil {
			return err
		}
		inserted = tag.RowsAffected() > 0
		return nil
	})
	if err != nil {
		return err
	}
	if inserted {
		s.announce(coord.NoticeScheduled)
	}
	return nil
}

// ChangeTimer schedules or cancels a reactor timer ordered by the triggering
// event's (shard, seq) or timestamp.
func (s *Store) ChangeTimer(ctx context.Context, tx store.Tx, c store.TimerChange) error {
	var lastShard int16
	var lastSeq int64
	var lastAt time.Time
	err := tx.QueryRow(ctx,
		`SELECT last_shard, last_seq, last_at FROM urdr_timers WHERE timer = $1`,
		c.Timer,
	).Scan(&lastShard, &lastSeq, &lastAt)
	if err == nil {
		if c.Key.Shard == lastShard {
			if c.Key.Seq <= uint64(lastSeq) {
				return nil
			}
		} else {
			if c.RecordedAt.Before(lastAt) ||
				(c.RecordedAt.Equal(lastAt) && (c.Key.Shard < lastShard || (c.Key.Shard == lastShard && c.Key.Seq <= uint64(lastSeq)))) {
				return nil
			}
		}
	} else if !errors.Is(err, store.ErrNoRows) {
		return err
	}

	if err := tx.Exec(ctx, `DELETE FROM urdr_schedule WHERE timer = $1`, c.Timer); err != nil {
		return err
	}
	at := c.RecordedAt
	if at.IsZero() {
		at = time.Now().UTC()
	}
	if err := tx.Exec(ctx, `
		INSERT INTO urdr_timers (timer, last_shard, last_seq, last_at)
		VALUES ($1, $2, $3, $4) ON CONFLICT (timer) DO UPDATE SET last_shard = EXCLUDED.last_shard, last_seq = EXCLUDED.last_seq, last_at = EXCLUDED.last_at `,
		c.Timer, c.Key.Shard, int64(c.Key.Seq), at.UTC(),
	); err != nil {
		return err
	}
	if c.Schedule != nil {
		sc := *c.Schedule
		if err := tx.Exec(ctx, `
			INSERT INTO urdr_schedule (key, timer, command, data, due_at, next_at, attempts, claim_until,
				 trace_parent, caused_by, correlation_id, actor)
			VALUES ($1, $2, $3, $4, $5, $5, 0, NULL, $6, $7, $8, $9) ON CONFLICT (key) DO UPDATE SET timer = EXCLUDED.timer, command = EXCLUDED.command, data = EXCLUDED.data, due_at = EXCLUDED.due_at, next_at = EXCLUDED.next_at, attempts = EXCLUDED.attempts, claim_until = EXCLUDED.claim_until, trace_parent = EXCLUDED.trace_parent, caused_by = EXCLUDED.caused_by, correlation_id = EXCLUDED.correlation_id, actor = EXCLUDED.actor `,
			sc.Key, c.Timer, sc.Command, sc.Data, sc.Due.UTC(),
			sc.TraceContext, sc.Origin.CausedBy.String(), sc.Origin.CorrelationID, sc.Origin.Actor,
		); err != nil {
			return err
		}
	}
	return nil
}

// Due claims up to limit scheduled commands that are due now using
// SELECT ... FOR UPDATE SKIP LOCKED.
func (s *Store) Due(ctx context.Context, limit int) ([]store.Scheduled, time.Duration, error) {
	if limit <= 0 {
		return nil, -1, nil
	}
	var due []store.Scheduled
	var nextDelay time.Duration = -1
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		due = nil
		nextDelay = -1
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return err
		}
		claimUntil := now.Add(scheduleClaimDuration)
		rows, err := tx.Query(ctx, `
			SELECT key, timer, command, data, due_at, next_at, attempts,
			       trace_parent, caused_by, correlation_id, actor
			FROM urdr_schedule
			WHERE next_at <= $1
			ORDER BY next_at ASC, key ASC
			LIMIT $2
			FOR UPDATE SKIP LOCKED`,
			now, limit,
		)
		if err != nil {
			return err
		}
		var keys []string
		for rows.Next() {
			var sc store.Scheduled
			var causedBy string
			if err := rows.Scan(
				&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.Next, &sc.Attempts,
				&sc.TraceContext, &causedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor,
			); err != nil {
				rows.Close()
				return err
			}
			cb, err := store.ParseEventKey(causedBy)
			if err != nil {
				rows.Close()
				return err
			}
			sc.Origin.CausedBy = cb
			sc.Claim = claimUntil
			due = append(due, sc)
			keys = append(keys, sc.Key)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(keys) > 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE urdr_schedule
				SET next_at = $1, claim_until = $1
				WHERE key = ANY($2)`,
				claimUntil, keys,
			); err != nil {
				return err
			}
		}
		var earliest *time.Time
		if err := tx.QueryRow(ctx,
			`SELECT MIN(next_at) FROM urdr_schedule WHERE next_at > $1`, now,
		).Scan(&earliest); err != nil {
			return err
		}
		if earliest != nil {
			nextDelay = max(earliest.Sub(now), 0)
		}
		return nil
	})
	return due, nextDelay, err
}

// Done deletes a claimed scheduled command if its claim still matches.
func (s *Store) Done(ctx context.Context, sc store.Scheduled) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`DELETE FROM urdr_schedule WHERE key = $1 AND claim_until = $2`,
			sc.Key, sc.Claim.UTC(),
		)
		return err
	})
}

// PutOff delays a failed scheduled command with exponential backoff (1s..1h)
// while its claim stands.
func (s *Store) PutOff(ctx context.Context, sc store.Scheduled) error {
	delay := time.Second << min(sc.Attempts, 12)
	if delay > time.Hour {
		delay = time.Hour
	}
	return s.runTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE urdr_schedule
			SET attempts = attempts + 1,
			    next_at = now() + $1::INTERVAL,
			    claim_until = NULL
			WHERE key = $2 AND claim_until = $3`,
			delay, sc.Key, sc.Claim.UTC(),
		)
		return err
	})
}

// Unschedule deletes a scheduled command by key.
func (s *Store) Unschedule(ctx context.Context, key string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
	return err
}

// Schedules lists scheduled commands matching f, soonest first.
func (s *Store) Schedules(ctx context.Context, f store.ScheduleFilter) ([]store.Scheduled, error) {
	q := `SELECT key, timer, command, data, due_at, next_at, attempts,
	             trace_parent, caused_by, correlation_id, actor
	      FROM urdr_schedule WHERE true`
	var args []any
	add := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if f.Command != "" {
		q += " AND command = " + add(f.Command)
	}
	if f.Reactor != "" {
		prefix := store.TimerPrefix(f.Reactor)
		_, _, to := (store.StreamFilter{Prefix: prefix}).Bounds()
		q += " AND timer >= " + add(prefix)
		if to != "" {
			q += " AND timer < " + add(to)
		}
	}
	if f.After.Key != "" {
		q += fmt.Sprintf(" AND (next_at, key) > (%s, %s)", add(f.After.Next.UTC()), add(f.After.Key))
	}
	q += " ORDER BY next_at ASC, key ASC"
	if f.Limit > 0 {
		q += " LIMIT " + add(f.Limit)
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Scheduled
	for rows.Next() {
		var sc store.Scheduled
		var causedBy string
		if err := rows.Scan(
			&sc.Key, &sc.Timer, &sc.Command, &sc.Data, &sc.Due, &sc.Next, &sc.Attempts,
			&sc.TraceContext, &causedBy, &sc.Origin.CorrelationID, &sc.Origin.Actor,
		); err != nil {
			return nil, err
		}
		cb, err := store.ParseEventKey(causedBy)
		if err != nil {
			return nil, err
		}
		sc.Origin.CausedBy = cb
		out = append(out, sc)
	}
	return out, rows.Err()
}

// CancelScheduled deletes a scheduled command and records RequestUnschedule.
func (s *Store) CancelScheduled(ctx context.Context, key, actor string) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM urdr_schedule WHERE key = $1`, key)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrNotScheduled
		}
		return recordInstantRequestTx(ctx, tx, store.RequestUnschedule, key, store.EventKey{}, actor)
	})
}

// Overdue counts due scheduled commands not yet completed.
func (s *Store) Overdue(ctx context.Context) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM urdr_schedule WHERE due_at <= now()`).Scan(&n)
	return n, err
}

func recordInstantRequestTx(ctx context.Context, tx pgx.Tx, kind store.RequestKind, name string, key store.EventKey, actor string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO urdr_requests (kind, name, shard, seq, actor, state, requested_at, finished_at)
		VALUES ($1, $2, $3, $4, $5, $6, now(), now())`,
		string(kind), name, key.Shard, int64(key.Seq), actor, int16(store.RequestSucceeded),
	)
	return err
}

// Request records a pending operator request and announces NoticeRequested.
func (s *Store) Request(ctx context.Context, r store.Request) (uint64, error) {
	var id int64
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			INSERT INTO urdr_requests (kind, name, shard, seq, actor, state, requested_at)
			VALUES ($1, $2, $3, $4, $5, $6, now())
			RETURNING id`,
			string(r.Kind), r.Name, r.Key.Shard, int64(r.Key.Seq), r.Actor, int16(store.RequestPending),
		).Scan(&id)
	})
	if err != nil {
		return 0, err
	}
	s.announce(coord.NoticeRequested)
	return uint64(id), nil
}

// ClaimRequests claims up to limit pending requests for names.
func (s *Store) ClaimRequests(ctx context.Context, names []string, limit int) ([]store.Request, error) {
	if len(names) == 0 || limit <= 0 {
		return nil, nil
	}
	var claimed []store.Request
	err := s.runTx(ctx, func(tx pgx.Tx) error {
		claimed = nil
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return err
		}
		// Expire requests that went unclaimed past RequestExpiry or exhausted
		// claims. Split by state so PostgreSQL uses urdr_requests_state
		// without locking live pending rows of other names.
		if _, err := tx.Exec(ctx, `
			UPDATE urdr_requests
			SET state = $1, claim_until = NULL, finished_at = $2
			WHERE state = $3 AND requested_at <= $4`,
			int16(store.RequestExpired), now,
			int16(store.RequestPending), now.Add(-store.RequestExpiry),
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE urdr_requests
			SET state = $1, claim_until = NULL, finished_at = $2
			WHERE state = $3 AND claim_until <= $2 AND claims >= $4`,
			int16(store.RequestExpired), now,
			int16(store.RequestRunning), store.RequestClaims,
		); err != nil {
			return err
		}
		// Return timed-out running claims with remaining attempts to pending.
		if _, err := tx.Exec(ctx, `
			UPDATE urdr_requests
			SET state = $1, claim_until = NULL
			WHERE state = $2 AND claim_until <= $3 AND claims < $4`,
			int16(store.RequestPending), int16(store.RequestRunning), now, store.RequestClaims,
		); err != nil {
			return err
		}

		claimUntil := now.Add(store.RequestClaim)
		rows, err := tx.Query(ctx, `
			SELECT id, kind, name, shard, seq, actor, requested_at
			FROM urdr_requests
			WHERE state = $1 AND name = ANY($2)
			ORDER BY requested_at ASC, id ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED`,
			int16(store.RequestPending), names, limit,
		)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var r store.Request
			var id, seq int64
			var sh int16
			var kind string
			if err := rows.Scan(&id, &kind, &r.Name, &sh, &seq, &r.Actor, &r.RequestedAt); err != nil {
				rows.Close()
				return err
			}
			r.ID = uint64(id)
			r.Kind = store.RequestKind(kind)
			r.Key = store.EventKey{Shard: sh, Seq: uint64(seq)}
			r.State = store.RequestRunning
			claimed = append(claimed, r)
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(ids) > 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE urdr_requests
				SET state = $1, claims = claims + 1, claim_until = $2
				WHERE id = ANY($3)`,
				int16(store.RequestRunning), claimUntil, ids,
			); err != nil {
				return err
			}
		}
		return nil
	})
	return claimed, err
}

// ExtendRequest extends a running request's claim.
func (s *Store) ExtendRequest(ctx context.Context, id uint64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE urdr_requests
		SET claim_until = now() + $1::INTERVAL
		WHERE id = $2 AND state = $3`,
		store.RequestClaim, int64(id), int16(store.RequestRunning),
	)
	return err
}

// FinishRequest marks a request succeeded or failed.
func (s *Store) FinishRequest(ctx context.Context, id uint64, failure string) error {
	state := store.RequestSucceeded
	if failure != "" {
		state = store.RequestFailed
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE urdr_requests
		SET state = $1, error = $2, claim_until = NULL, finished_at = now()
		WHERE id = $3`,
		int16(state), failure, int64(id),
	)
	return err
}

// CancelRequest cancels a pending request.
func (s *Store) CancelRequest(ctx context.Context, id uint64) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE urdr_requests
			SET state = $1, claim_until = NULL, finished_at = now()
			WHERE id = $2
			  AND (
			      (state = $3 AND requested_at > now() - $5::INTERVAL)
			   OR (state = $4 AND claim_until <= now() AND claims < $6)
			  )`,
			int16(store.RequestCanceled), int64(id),
			int16(store.RequestPending), int16(store.RequestRunning),
			store.RequestExpiry, store.RequestClaims,
		)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return store.ErrNotPending
		}
		return nil
	})
}

// Requests lists operator requests matching f, newest first.
func (s *Store) Requests(ctx context.Context, f store.RequestFilter) ([]store.Request, error) {
	var args []any
	add := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	expiryArg := add(store.RequestExpiry)
	maxClaimsArg := add(store.RequestClaims)
	q := fmt.Sprintf(`
		SELECT id, kind, name, shard, seq, actor,
		       CASE
		           WHEN state = %d AND requested_at <= now() - %s::INTERVAL THEN %d
		           WHEN state = %d AND claim_until <= now() AND claims >= %s THEN %d
		           WHEN state = %d AND claim_until <= now() THEN %d
		           ELSE state
		       END AS eff_state,
		       error, requested_at, finished_at
		FROM urdr_requests WHERE true`,
		store.RequestPending, expiryArg, store.RequestExpired,
		store.RequestRunning, maxClaimsArg, store.RequestExpired,
		store.RequestRunning, store.RequestPending,
	)
	if f.ID > 0 {
		q += " AND id = " + add(int64(f.ID))
	}
	if f.Name != "" {
		q += " AND name = " + add(f.Name)
	}
	if f.Before > 0 {
		q += " AND id < " + add(int64(f.Before))
	}
	if f.Open {
		q += fmt.Sprintf(
			" AND ((state = %d AND requested_at > now() - %s::INTERVAL) OR (state = %d AND (claim_until > now() OR claims < %s)))",
			store.RequestPending, expiryArg, store.RequestRunning, maxClaimsArg,
		)
	}
	q += " ORDER BY id DESC"
	if f.Limit > 0 {
		q += " LIMIT " + add(f.Limit)
	}
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Request
	for rows.Next() {
		var r store.Request
		var id, seq int64
		var sh, state int16
		var kind string
		var finished *time.Time
		if err := rows.Scan(&id, &kind, &r.Name, &sh, &seq, &r.Actor, &state, &r.Error, &r.RequestedAt, &finished); err != nil {
			return nil, err
		}
		r.ID = uint64(id)
		r.Kind = store.RequestKind(kind)
		r.Key = store.EventKey{Shard: sh, Seq: uint64(seq)}
		r.State = store.RequestState(state)
		if finished != nil {
			r.FinishedAt = *finished
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// PurgeRequests deletes finished or expired requests older than age.
func (s *Store) PurgeRequests(ctx context.Context, age time.Duration) error {
	if age < 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		DELETE FROM urdr_requests
		WHERE state IN ($1, $2, $3, $4)
		  AND COALESCE(finished_at, requested_at) <= now() - $5::INTERVAL`,
		int16(store.RequestSucceeded), int16(store.RequestFailed),
		int16(store.RequestCanceled), int16(store.RequestExpired), age,
	)
	return err
}

// Register upserts registered application components in urdr_registry.
func (s *Store) Register(ctx context.Context, entries []store.RegistryEntry) error {
	if len(entries) == 0 {
		return nil
	}
	return s.runTx(ctx, func(tx pgx.Tx) error {
		var batch pgx.Batch
		for _, e := range entries {
			batch.Queue(`
				INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at)
				VALUES ($1, $2, $3, $4, $5, now(), now())
				ON CONFLICT (kind, name, digest)
				DO UPDATE SET version = excluded.version, last_seen_at = now()`,
				string(e.Kind), e.Name, e.Digest, e.Data, e.Version,
			)
		}
		br := tx.SendBatch(ctx, &batch)
		for range batch.Len() {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return err
			}
		}
		return br.Close()
	})
}

// Registry returns all registered entries without their Data blobs.
func (s *Store) Registry(ctx context.Context) ([]store.RegistryEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT kind, name, digest, version, first_seen_at, last_seen_at
		FROM urdr_registry
		ORDER BY kind ASC, name ASC, first_seen_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.RegistryEntry
	for rows.Next() {
		var e store.RegistryEntry
		var kind string
		if err := rows.Scan(&kind, &e.Name, &e.Digest, &e.Version, &e.FirstSeenAt, &e.LastSeenAt); err != nil {
			return nil, err
		}
		e.Kind = store.Kind(kind)
		out = append(out, e)
	}
	return out, rows.Err()
}

// RegistryData populates Data on each entry in entries.
func (s *Store) RegistryData(ctx context.Context, entries []store.RegistryEntry) error {
	if len(entries) == 0 {
		return nil
	}
	var batch pgx.Batch
	for _, e := range entries {
		batch.Queue(
			`SELECT data FROM urdr_registry WHERE kind = $1 AND name = $2 AND digest = $3`,
			string(e.Kind), e.Name, e.Digest,
		)
	}
	br := s.pool.SendBatch(ctx, &batch)
	for i := range entries {
		var data []byte
		err := br.QueryRow().Scan(&data)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			_ = br.Close()
			return err
		}
		entries[i].Data = data
	}
	return br.Close()
}

// Activity counts events stored since since across time buckets of duration bucket.
func (s *Store) Activity(ctx context.Context, since time.Time, bucket time.Duration, limit int) (store.Activity, error) {
	var total int64
	if err := s.pool.QueryRow(ctx, `SELECT COALESCE(SUM(seq), 0) FROM urdr_shards`).Scan(&total); err != nil {
		return store.Activity{}, err
	}
	act := store.Activity{TotalEvents: uint64(total)}
	if limit <= 0 || bucket <= 0 {
		return act, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT stream_type, event_case, recorded_at
		FROM urdr_events
		WHERE recorded_at >= $1
		ORDER BY recorded_at DESC
		LIMIT $2`,
		since.UTC(), limit+1,
	)
	if err != nil {
		return store.Activity{}, err
	}
	defer rows.Close()
	type countKey struct {
		bucket int
		typ    string
		ev     string
	}
	counts := map[countKey]int{}
	n := 0
	for rows.Next() {
		var typ, ev string
		var at time.Time
		if err := rows.Scan(&typ, &ev, &at); err != nil {
			return store.Activity{}, err
		}
		n++
		if n > limit {
			act.Partial = true
			break
		}
		b := int(at.Sub(since) / bucket)
		if b < 0 {
			b = 0
		}
		counts[countKey{bucket: b, typ: typ, ev: ev}]++
	}
	if err := rows.Err(); err != nil {
		return store.Activity{}, err
	}
	for k, c := range counts {
		act.Counts = append(act.Counts, store.ActivityCount{
			Bucket:     k.bucket,
			StreamType: k.typ,
			Event:      k.ev,
			Count:      c,
		})
	}
	return act, nil
}
