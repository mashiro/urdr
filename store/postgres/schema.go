package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr/store"
)

const schemaVersion = "14"

var schemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS urdr_routes (
 domain TEXT NOT NULL, partition_key TEXT NOT NULL, cell TEXT NOT NULL,
 PRIMARY KEY(domain,partition_key)
 )`,
	`ALTER TABLE urdr_routes ADD COLUMN IF NOT EXISTS target TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE urdr_routes ADD COLUMN IF NOT EXISTS previous_cell TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE urdr_routes ADD COLUMN IF NOT EXISTS visited TEXT[] NOT NULL DEFAULT '{}'`,
	`ALTER TABLE urdr_routes ADD COLUMN IF NOT EXISTS phase TEXT NOT NULL DEFAULT ''`,
	`CREATE TABLE IF NOT EXISTS urdr_domains (
       domain TEXT PRIMARY KEY, stream_type TEXT NOT NULL, shards INT NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS urdr_cells (
       domain TEXT NOT NULL, cell TEXT NOT NULL, stream_type TEXT NOT NULL, source_id TEXT UNIQUE NOT NULL,
       PRIMARY KEY(domain,cell))`,
	`ALTER TABLE urdr_cells ADD COLUMN IF NOT EXISTS rebalance BOOLEAN NOT NULL DEFAULT false`,
	`ALTER TABLE urdr_domains ADD COLUMN IF NOT EXISTS buckets INT NOT NULL DEFAULT 0`,
	`ALTER TABLE urdr_domains ADD COLUMN IF NOT EXISTS storage BOOLEAN NOT NULL DEFAULT false`,
	`ALTER TABLE urdr_domains ADD COLUMN IF NOT EXISTS discovery BOOLEAN NOT NULL DEFAULT false`,
	`ALTER TABLE urdr_cells ADD COLUMN IF NOT EXISTS endpoint TEXT NOT NULL DEFAULT ''`,
	`ALTER TABLE urdr_cells ADD COLUMN IF NOT EXISTS seeded BOOLEAN NOT NULL DEFAULT false`,
	`ALTER TABLE urdr_cells ADD COLUMN IF NOT EXISTS address_version BIGINT NOT NULL DEFAULT 0`,
	`ALTER TABLE urdr_cells ADD COLUMN IF NOT EXISTS live_until TIMESTAMPTZ`,
	`CREATE TABLE IF NOT EXISTS urdr_route_queue (
 domain TEXT NOT NULL, recipient TEXT NOT NULL, partition_key TEXT NOT NULL,
 receipt UUID NOT NULL DEFAULT gen_random_uuid(), PRIMARY KEY(domain,recipient,partition_key))`,
	`CREATE INDEX IF NOT EXISTS urdr_queue_key ON urdr_route_queue(domain,partition_key)`,
	`CREATE TABLE IF NOT EXISTS urdr_route_replica (
 partition_key TEXT PRIMARY KEY, owner TEXT NOT NULL, hops INT NOT NULL)`,
	`CREATE TABLE IF NOT EXISTS urdr_peer_replica (
 cell TEXT PRIMARY KEY, endpoint TEXT NOT NULL, address_version BIGINT NOT NULL)`,
	routePublication,
	`CREATE UNIQUE INDEX IF NOT EXISTS urdr_cell_endpoint ON urdr_cells(domain,endpoint) WHERE endpoint<>''`,
	`CREATE INDEX IF NOT EXISTS urdr_route_work ON urdr_routes(domain,cell,phase,partition_key) WHERE phase<>''`,
	`CREATE INDEX IF NOT EXISTS urdr_route_target ON urdr_routes(domain,target,phase,partition_key) WHERE phase<>''`,
	`CREATE TABLE IF NOT EXISTS urdr_partitions (
       stream_type TEXT NOT NULL, stream_id TEXT NOT NULL, state TEXT NOT NULL, peer TEXT NOT NULL DEFAULT '',
       PRIMARY KEY(stream_type,stream_id))`,
	`CREATE OR REPLACE FUNCTION urdr_lock_owner(typ text,id text) RETURNS void LANGUAGE plpgsql AS $$
 BEGIN
 PERFORM 1 FROM urdr_partitions WHERE stream_type=typ AND stream_id=urdr_partition_id(id) AND state='active' FOR SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION 'urdr: partition %/% is fenced',typ,id USING ERRCODE='UR001'; END IF;
 END $$`,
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
	// Imported history participates in folds but never in local log delivery.
	`CREATE TABLE IF NOT EXISTS urdr_imports (LIKE urdr_events, origin TEXT NOT NULL,
       PRIMARY KEY(shard,stream_type,stream_id,version))`,
	`CREATE TABLE IF NOT EXISTS urdr_transfers (
 domain TEXT NOT NULL, stream_id TEXT NOT NULL, version BIGINT NOT NULL,
 updated_at TIMESTAMPTZ, deleted_at TIMESTAMPTZ, PRIMARY KEY(domain,stream_id))`,
	`ALTER TABLE urdr_transfers ADD COLUMN IF NOT EXISTS bucket TEXT`,
	`CREATE INDEX IF NOT EXISTS urdr_transfer_bucket ON urdr_transfers(domain,bucket)`,
	`CREATE TABLE IF NOT EXISTS urdr_transfer_events (LIKE urdr_imports, domain TEXT NOT NULL,
 PRIMARY KEY(domain,stream_id,version))`,
	`CREATE TABLE IF NOT EXISTS urdr_transfer_commands (LIKE urdr_commands, domain TEXT NOT NULL,
 PRIMARY KEY(domain,stream_id,key))`,
	`CREATE UNIQUE INDEX IF NOT EXISTS urdr_events_log ON urdr_events (shard, seq)`,
	`CREATE INDEX IF NOT EXISTS urdr_events_recent ON urdr_events (recorded_at DESC)`,
	`CREATE INDEX IF NOT EXISTS urdr_commands_recorded_at ON urdr_commands (recorded_at)`,
	`CREATE INDEX IF NOT EXISTS urdr_commands_ephemeral_recorded_at ON urdr_commands (recorded_at) WHERE key LIKE 'g.%'`,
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
func (s *Store) Migrate(ctx context.Context, also func(context.Context, store.Writer) error) error {
	// A migrated database of this version and shard count is found so in
	// one call, so concurrent and repeated Migrate calls are instant.
	ok, err := s.migrated(ctx)
	if err != nil {
		return err
	}
	if !ok {
		// The schema and what a database starts with are one query, and so
		// one transaction.
		if err := s.execDDL(ctx, append(slices.Clone(schemaDDL), s.startStatements()...)...); err != nil {
			return fmt.Errorf("postgres: migrate DDL: %w", err)
		}
		// The read verifies the migration and learns the database's
		// identity here, not in the first command.
		if ok, err := s.migrated(ctx); err != nil {
			return err
		} else if !ok {
			return errors.New("postgres: the database is not migrated after its migration")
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

// migrated reports whether the database has this version's schema, and
// learns the database's identity when it has. A database migrated with
// another number of shards is an error, whatever its version.
func (s *Store) migrated(ctx context.Context) (bool, error) {
	// The rows carry an error of the query.
	rows, _ := s.pool.Query(ctx, `SELECT key, value FROM urdr_meta WHERE key IN ('schema_version', 'shard_count', 'source_id', 'partition_endpoint', 'partition_cell')`, once)
	vals, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) ([2]string, error) {
		var kv [2]string
		return kv, row.Scan(&kv[0], &kv[1])
	})
	if err != nil {
		// A new database has no table to read.
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "42P01" {
			return false, nil
		}
		return false, err
	}
	meta := map[string]string{}
	for _, kv := range vals {
		meta[kv[0]] = kv[1]
	}
	sc, ok := meta["shard_count"]
	if !ok {
		return false, nil
	}
	n, err := strconv.Atoi(sc)
	if err != nil {
		return false, fmt.Errorf("postgres: invalid shard_count %q in urdr_meta: %w", sc, err)
	}
	if n != s.shards {
		return false, fmt.Errorf("postgres: database has %d shards, store configured with %d", n, s.shards)
	}
	if meta["schema_version"] != schemaVersion {
		return false, nil
	}
	// The database's identity came with the read: the process's first
	// command does not read it.
	id := meta["source_id"]
	if id == "" {
		return false, nil
	}
	if _, enrolled := meta["partition_endpoint"]; enrolled {
		s.cellReads.Store(true)
	} else if _, enrolled := meta["partition_cell"]; enrolled {
		s.cellReads.Store(true)
	}
	s.source.Store(&id)
	return true, nil
}

// schemaTx serializes catalog changes across concurrent application startups.
// READ COMMITTED takes a fresh catalog snapshot after acquiring the lock.
// execDDL runs statements that change the schema as one transaction, after
// the others that do: they are one query, which PostgreSQL runs in order as
// a transaction, in one round trip. The statements take no arguments.
func (s *Store) execDDL(ctx context.Context, statements ...string) error {
	_, err := s.pool.Exec(ctx, "SELECT pg_advisory_xact_lock(1970431090)"+statementsApart+strings.Join(statements, statementsApart))
	return err
}

// startStatements are what a database starts with: its number of shards,
// which the first migration decides, the schema's version, the database's
// identity and a row for each shard. A database of another number of
// shards keeps its version and its rows.
func (s *Store) startStatements() []string {
	shards := strconv.Itoa(s.shards)
	mine := `EXISTS (SELECT 1 FROM urdr_meta WHERE key = 'shard_count' AND value = '` + shards + `')`
	return []string{
		`INSERT INTO urdr_meta (key, value) VALUES ('shard_count', '` + shards + `') ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_meta (key, value) SELECT 'schema_version', '` + schemaVersion + `' WHERE ` + mine + `
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value`,
		`INSERT INTO urdr_meta (key, value) VALUES ('source_id', gen_random_uuid()::TEXT) ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_shards (shard, seq) SELECT n, 0 FROM generate_series(0, ` + strconv.Itoa(s.shards-1) + `) AS n WHERE ` + mine + `
			ON CONFLICT (shard) DO NOTHING`,
	}
}
