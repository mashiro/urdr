package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

const schemaVersion = "7"

var schemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS urdr_routes (
 domain TEXT NOT NULL, partition_key TEXT NOT NULL, cell TEXT NOT NULL,
 PRIMARY KEY(domain,partition_key)
 )`,
	`CREATE TABLE IF NOT EXISTS urdr_workers (
  scope TEXT NOT NULL, id TEXT NOT NULL, disabled INT8[] NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL, PRIMARY KEY(scope,id)
 )`,
	`CREATE TABLE IF NOT EXISTS urdr_meta (
		key   TEXT PRIMARY KEY,
		value TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_shards (
		shard INT2 PRIMARY KEY,
		seq   INT8 NOT NULL DEFAULT 0
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_streams (
		stream_type TEXT        NOT NULL,
		stream_id   TEXT        NOT NULL,
		shard       INT2        NOT NULL,
		version     INT8        NOT NULL,
		updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (stream_type, stream_id)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_events (
		shard          INT2        NOT NULL,
		seq            INT8        NOT NULL,
		stream_type    TEXT        NOT NULL,
		stream_id      TEXT        NOT NULL,
		version        INT8        NOT NULL,
		event_case     TEXT        NOT NULL,
		data           BYTEA       NOT NULL,
		recorded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
		stored_at      TIMESTAMPTZ DEFAULT now(),
		command        TEXT        NOT NULL DEFAULT '',
		run_id         TEXT        NOT NULL DEFAULT '',
		caused_by      TEXT        NOT NULL DEFAULT '',
		correlation_id TEXT        NOT NULL DEFAULT '',
		actor          TEXT        NOT NULL DEFAULT '',
		trace_parent   TEXT        NOT NULL DEFAULT '',
		PRIMARY KEY (shard, stream_type, stream_id, version)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_snapshots (
		shard         INT2        NOT NULL,
		stream_type   TEXT        NOT NULL,
		stream_id     TEXT        NOT NULL,
		state_version TEXT        NOT NULL,
		version       INT8        NOT NULL,
		data          BYTEA       NOT NULL,
		recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (shard, stream_type, stream_id, state_version)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_deleted (
		shard       INT2        NOT NULL,
		stream_type TEXT        NOT NULL,
		stream_id   TEXT        NOT NULL,
		deleted_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (shard, stream_type, stream_id)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_commands (
		key         TEXT        NOT NULL,
		stream_type TEXT        NOT NULL DEFAULT '',
		stream_id   TEXT        NOT NULL DEFAULT '',
		second_type TEXT        NOT NULL DEFAULT '',
		second_id   TEXT        NOT NULL DEFAULT '',
		version     INT8        NOT NULL DEFAULT 0,
		second_ver  INT8        NOT NULL DEFAULT 0,
		command     TEXT        NOT NULL DEFAULT '',
		token       TEXT        NOT NULL DEFAULT '',
		rejection   BYTEA,
		recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (key)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_unique (
		namespace   TEXT NOT NULL,
		value       TEXT NOT NULL,
		stream_type TEXT NOT NULL,
		stream_id   TEXT NOT NULL,
		PRIMARY KEY (namespace, value)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_views (
		name           TEXT        PRIMARY KEY,
		active_version INT8        NOT NULL DEFAULT 0,
		updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_followers (
		name       TEXT        NOT NULL,
		shard      INT2        NOT NULL,
		seq        INT8        NOT NULL DEFAULT 0,
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (name, shard)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_leases (
		name       TEXT        PRIMARY KEY,
		owner      TEXT        NOT NULL,
		expires_at TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_paused (
		name      TEXT        PRIMARY KEY,
		paused_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_failures (
		name       TEXT        NOT NULL,
		shard      INT2        NOT NULL,
		seq        INT8        NOT NULL DEFAULT 0,
		error      TEXT        NOT NULL,
		stopped    BOOL        NOT NULL DEFAULT false,
		since      TIMESTAMPTZ NOT NULL DEFAULT now(),
		updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (name, shard)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_skipped (
		name        TEXT        NOT NULL,
		shard       INT2        NOT NULL,
		seq         INT8        NOT NULL,
		error       TEXT        NOT NULL,
		recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (name, shard, seq)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_steps (
		reactor     TEXT        NOT NULL,
		shard       INT2        NOT NULL,
		seq         INT8        NOT NULL,
		step_name   TEXT        NOT NULL,
		result_type TEXT        NOT NULL DEFAULT '',
		data        BYTEA,
		recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (reactor, shard, seq, step_name)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_projection_versions (
		name    TEXT PRIMARY KEY,
		version INT8 NOT NULL,
		digest  TEXT NOT NULL DEFAULT ''
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_schedule (
		key            TEXT        NOT NULL,
		timer          TEXT        NOT NULL DEFAULT '',
		command        TEXT        NOT NULL,
		data           BYTEA       NOT NULL,
		due_at         TIMESTAMPTZ NOT NULL,
		next_at        TIMESTAMPTZ NOT NULL,
		attempts       INT4        NOT NULL DEFAULT 0,
		claim_until    TIMESTAMPTZ,
		trace_parent   TEXT        NOT NULL DEFAULT '',
		caused_by      TEXT        NOT NULL DEFAULT '',
		correlation_id TEXT        NOT NULL DEFAULT '',
		actor          TEXT        NOT NULL DEFAULT '',
		PRIMARY KEY (key)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_timers (
		timer      TEXT        PRIMARY KEY,
		last_shard INT2        NOT NULL,
		last_seq   INT8        NOT NULL,
		last_at    TIMESTAMPTZ NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_requests (
		id           INT8        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		kind         TEXT        NOT NULL,
		name         TEXT        NOT NULL,
		shard        INT2        NOT NULL DEFAULT 0,
		seq          INT8        NOT NULL DEFAULT 0,
		actor        TEXT        NOT NULL DEFAULT '',
		state        INT2        NOT NULL DEFAULT 0,
		error        TEXT        NOT NULL DEFAULT '',
		claims       INT4        NOT NULL DEFAULT 0,
		claim_until  TIMESTAMPTZ,
		requested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		finished_at  TIMESTAMPTZ
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_registry (
		kind          TEXT        NOT NULL,
		name          TEXT        NOT NULL,
		digest        TEXT        NOT NULL,
		data          BYTEA       NOT NULL,
		version       TEXT        NOT NULL DEFAULT '',
		first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (kind, name, digest)
	)`,
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS request_hash BYTEA NOT NULL DEFAULT ''`,
	// Whether the timer's last change left a schedule, and whether the one
	// before did: a cancellation then knows without reading urdr_schedule
	// whether there can be a row to cancel. Timers recorded before these
	// columns count as scheduled.
	`ALTER TABLE urdr_timers ADD COLUMN IF NOT EXISTS scheduled BOOLEAN NOT NULL DEFAULT true`,
	`ALTER TABLE urdr_timers ADD COLUMN IF NOT EXISTS was_scheduled BOOLEAN NOT NULL DEFAULT true`,
	// The database's clock at the append, beside the appending process's in
	// recorded_at. An event recorded before the column has none, and its
	// recorded_at was the database's.
	`ALTER TABLE urdr_events ADD COLUMN IF NOT EXISTS stored_at TIMESTAMPTZ`,
	`ALTER TABLE urdr_events ALTER COLUMN stored_at SET DEFAULT now()`,
	`CREATE UNIQUE INDEX IF NOT EXISTS urdr_events_log ON urdr_events (shard, seq)`,
	`CREATE INDEX IF NOT EXISTS urdr_events_recent ON urdr_events (recorded_at DESC)`,
	`CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at)`,
	`CREATE INDEX IF NOT EXISTS urdr_unique_stream ON urdr_unique (stream_type, stream_id, namespace)`,
	`CREATE INDEX IF NOT EXISTS urdr_schedule_next ON urdr_schedule (next_at, key)`,
	// A timer has one schedule row, which a timer change replaces through
	// this index without reading the table.
	`DROP INDEX IF EXISTS urdr_schedule_timer`,
	`CREATE UNIQUE INDEX IF NOT EXISTS urdr_schedule_one_per_timer ON urdr_schedule (timer) WHERE timer <> ''`,
	`CREATE INDEX IF NOT EXISTS urdr_requests_state ON urdr_requests (state, requested_at)`,
	`CREATE INDEX IF NOT EXISTS urdr_requests_name_state ON urdr_requests (name, state, requested_at)`,
}

// Migrate creates urdr's PostgreSQL tables, persists/verifies shard_count,
// initializes all shard rows, and runs also if non-nil.
func (s *Store) Migrate(ctx context.Context, also func(context.Context, store.Tx) error) error {
	// Fast check: if already migrated with matching version and shard_count,
	// skip DDL statements so concurrent/repeated Migrate calls are instant.
	if ok, err := s.isMigrated(ctx); err != nil {
		return err
	} else if !ok {
		if err := s.schemaTx(ctx, func(tx pgx.Tx) error {
			for _, stmt := range schemaDDL {
				if _, err := tx.Exec(ctx, stmt); err != nil {
					return fmt.Errorf("postgres: migrate DDL: %w", err)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if err := s.initMetaAndShards(ctx); err != nil {
			return err
		}
		// Learn the database's identity here, not in the first command.
		if _, err := s.Source(ctx); err != nil {
			return err
		}
	}
	if also == nil {
		return nil
	}
	// Run application migration hook under a migration lease so concurrent
	// startups take turns cleanly.
	lease, err := s.waitLease(ctx, "urdr:migrate")
	if err != nil {
		return err
	}
	defer func() { _ = lease.Release(context.Background()) }()
	return s.runTx(ctx, func(tx pgx.Tx) error {
		return also(ctx, &pgxTx{tx: tx})
	})
}

func (s *Store) isMigrated(ctx context.Context) (bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT key, value FROM urdr_meta WHERE key IN ('schema_version', 'shard_count', 'source_id')`)
	if err != nil {
		// Table doesn't exist yet (42P01).
		return false, nil
	}
	defer rows.Close()
	vals := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return false, err
		}
		vals[k] = v
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if vals["schema_version"] != schemaVersion {
		return false, nil
	}
	if sc, ok := vals["shard_count"]; ok {
		n, err := strconv.Atoi(sc)
		if err != nil {
			return false, fmt.Errorf("postgres: invalid shard_count %q in urdr_meta: %w", sc, err)
		}
		if n != s.shards {
			return false, fmt.Errorf("postgres: database has %d shards, store configured with %d", n, s.shards)
		}
		// The database's identity came with the read: the process's first
		// command does not read it.
		if id := vals["source_id"]; id != "" {
			s.source.Store(&id)
		}
		return true, nil
	}
	return false, nil
}

// schemaTx serializes catalog changes across concurrent application startups.
// READ COMMITTED takes a fresh catalog snapshot after acquiring the lock.
func (s *Store) schemaTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1970431090)`); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) execDDL(ctx context.Context, stmt string) error {
	return s.schemaTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, stmt)
		return err
	})
}

func (s *Store) initMetaAndShards(ctx context.Context) error {
	return s.runTx(ctx, func(tx pgx.Tx) error {
		var existing string
		err := tx.QueryRow(ctx, `SELECT value FROM urdr_meta WHERE key = 'shard_count'`).Scan(&existing)
		if err == nil {
			n, convErr := strconv.Atoi(existing)
			if convErr != nil {
				return fmt.Errorf("postgres: invalid shard_count %q: %w", existing, convErr)
			}
			if n != s.shards {
				return fmt.Errorf("postgres: database has %d shards, store configured with %d", n, s.shards)
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		} else {
			if _, err := tx.Exec(ctx,
				`INSERT INTO urdr_meta (key, value) VALUES ('shard_count', $1) ON CONFLICT (key) DO NOTHING`,
				strconv.Itoa(s.shards),
			); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO urdr_meta (key, value) VALUES ('schema_version', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value `,
			schemaVersion,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES('source_id',gen_random_uuid()::TEXT) ON CONFLICT(key) DO NOTHING`); err != nil {
			return err
		}
		_, err = tx.Exec(ctx,
			`INSERT INTO urdr_shards (shard, seq) SELECT generate_series(0, $1::INT2), 0 ON CONFLICT (shard) DO NOTHING`,
			int16(s.shards-1),
		)
		return err
	})
}
