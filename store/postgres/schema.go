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

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

const statementsApart = "\n;\n"
const schemaVersion = "52"

var schemaDDL = []string{
	`CREATE TABLE IF NOT EXISTS urdr_meta (
		key   TEXT PRIMARY KEY,
		value TEXT NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_shards (
		shard INT2 PRIMARY KEY,
		seq   INT8 NOT NULL DEFAULT 0
	)`,
	// The control row that every write to the shard locks and compares.
	`CREATE TABLE IF NOT EXISTS urdr_emission (
		shard   INT2 PRIMARY KEY,
		version INT8 NOT NULL
	)`,
	// The rows by which a deletion conflicts with commands that only read
	// (checkDeletions, markDeletion).
	`CREATE TABLE IF NOT EXISTS urdr_deletions (
		shard   INT2 PRIMARY KEY,
		changes INT8 NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_emission_records (
		key   TEXT COLLATE "C" PRIMARY KEY,
		value BYTEA NOT NULL
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_streams (
		stream_type TEXT        NOT NULL,
		stream_id   TEXT COLLATE "C" NOT NULL,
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
		-- The epoch of the commit. A restore starts another one for later events.
		epoch          TEXT        NOT NULL,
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
		-- A stream with a row takes no command. It is closed until an erasure
		-- is decided or aborted, and erasing while its events are still there.
		state       TEXT        NOT NULL DEFAULT 'deleted' CHECK (state IN ('closed', 'erasing', 'deleted')),
		PRIMARY KEY (shard, stream_type, stream_id)
	)`,
	`CREATE INDEX IF NOT EXISTS urdr_deleted_erasing ON urdr_deleted (shard, stream_type, stream_id) WHERE state='erasing'`,
	`CREATE TABLE IF NOT EXISTS urdr_commands (
		key         TEXT        NOT NULL,
		stream_type TEXT        NOT NULL DEFAULT '',
		stream_id   TEXT        NOT NULL DEFAULT '',
		second_type TEXT        NOT NULL DEFAULT '',
		second_id   TEXT        NOT NULL DEFAULT '',
		version     INT8        NOT NULL DEFAULT 0,
		second_ver  INT8        NOT NULL DEFAULT 0,
		-- How many events the command appended to each stream, and the
		-- sequence of the last one.
		events        INT2      NOT NULL DEFAULT 0,
		second_events INT2      NOT NULL DEFAULT 0,
		last_seq      INT8      NOT NULL DEFAULT 0,
		second_seq    INT8      NOT NULL DEFAULT 0,
		command     TEXT        NOT NULL DEFAULT '',
		epoch       TEXT        NOT NULL DEFAULT '',
		rejection   BYTEA,
		-- The end of the query period of the command's token.
		token_expires TIMESTAMPTZ NOT NULL DEFAULT now(),
		recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (key)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_decision_proofs (
  key BYTEA PRIMARY KEY,
  proof BYTEA NOT NULL
 )`,
	`CREATE TABLE IF NOT EXISTS urdr_unique (
		namespace   TEXT NOT NULL,
		value       TEXT NOT NULL,
		stream_type TEXT NOT NULL,
		stream_id   TEXT NOT NULL,
		PRIMARY KEY (namespace, value)
	)`,
	`ALTER TABLE urdr_unique ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 0`,
	`CREATE TABLE IF NOT EXISTS urdr_unique_generation (
        stream_type TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        namespace TEXT NOT NULL,
        generation BIGINT NOT NULL,
        pending BOOLEAN NOT NULL,
        PRIMARY KEY (stream_type, stream_id, namespace)
    )`,
	`CREATE INDEX IF NOT EXISTS urdr_unique_pending ON urdr_unique_generation (stream_type, stream_id, namespace) WHERE pending`,
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS request_hash BYTEA NOT NULL DEFAULT ''`,
	// The database's clock at the append, beside the appending process's in
	// recorded_at. An event recorded before the column has none, and its
	// recorded_at was the database's.
	`ALTER TABLE urdr_events ADD COLUMN IF NOT EXISTS stored_at TIMESTAMPTZ`,
	`ALTER TABLE urdr_events ALTER COLUMN stored_at SET DEFAULT now()`,
	`CREATE UNIQUE INDEX IF NOT EXISTS urdr_events_log ON urdr_events (shard, seq)`,
	`CREATE INDEX IF NOT EXISTS urdr_events_recent ON urdr_events (recorded_at DESC)`,
	// When the outcome may be forgotten. Null for never.
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ`,
	// The event and the handler of an effect, null for other commands, and whether
	// the purge has seen that the event is done.
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS event_shard INT2, ADD COLUMN IF NOT EXISTS event_seq INT8, ADD COLUMN IF NOT EXISTS processing_id TEXT,
	 ADD COLUMN IF NOT EXISTS event_done BOOLEAN NOT NULL DEFAULT false`,
	// Two purges each look for their own, and must not read those of the other.
	`CREATE INDEX IF NOT EXISTS urdr_commands_expired ON urdr_commands (expires_at) WHERE expires_at IS NOT NULL AND processing_id IS NULL`,
	`CREATE INDEX IF NOT EXISTS urdr_commands_expired_effects ON urdr_commands (expires_at) WHERE expires_at IS NOT NULL AND processing_id IS NOT NULL`,
	// The key in urdr_cell_state of the record of a request to another
	// application, which the purge removes with the row.
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS send_key TEXT`,
	// A send that a restore put back for a subscriber which is registered later has
	// no end until the processing ID has an owner that is not among the holders of
	// the backup (releaseSends). They are the same for each send of one restore.
	// The table with the many rows has one index, so a search in its order can use no
	// other one.
	`CREATE TABLE IF NOT EXISTS urdr_waiting_groups (
		processing_id TEXT COLLATE "C" NOT NULL,
		epoch         TEXT COLLATE "C" NOT NULL,
		holders       TEXT[] NOT NULL,
		PRIMARY KEY (processing_id, epoch)
	)`,
	`CREATE TABLE IF NOT EXISTS urdr_waiting_sends (
		processing_id TEXT COLLATE "C" NOT NULL,
		epoch         TEXT COLLATE "C" NOT NULL,
		key           TEXT COLLATE "C" NOT NULL,
		PRIMARY KEY (processing_id, epoch, key)
	)`,
	// A send that a restore put back. The first purge that looks at it decides by its
	// own retention how long it stays.
	`ALTER TABLE urdr_commands ADD COLUMN IF NOT EXISTS restored BOOLEAN NOT NULL DEFAULT false`,
	`DROP INDEX IF EXISTS urdr_commands_recorded_at`,
	`DROP INDEX IF EXISTS urdr_commands_ephemeral_recorded_at`,
	`CREATE INDEX IF NOT EXISTS urdr_unique_owner ON urdr_unique (stream_type, stream_id, namespace, generation)`,
	`DROP INDEX IF EXISTS urdr_unique_stream`,
	// The rows of lists. One without data is an index that the row is not in.
	`CREATE TABLE IF NOT EXISTS urdr_rows (
		stream_type TEXT NOT NULL,
		stream_id   TEXT COLLATE "C" NOT NULL,
		list        TEXT NOT NULL,
		idx         TEXT NOT NULL,
		value       TEXT COLLATE "C",
		sort        TEXT COLLATE "C",
		data        BYTEA,
		-- What the row was made from.
		version     INT8 NOT NULL,
		PRIMARY KEY (stream_type, stream_id, list, idx)
	)`,
	`CREATE INDEX IF NOT EXISTS urdr_rows_page ON urdr_rows (list, idx, value, sort, stream_id)`,
	// The streams whose row in a list is not the one of their events.
	`CREATE TABLE IF NOT EXISTS urdr_row_marks (
		list      TEXT NOT NULL,
		stream_id TEXT COLLATE "C" NOT NULL,
		PRIMARY KEY (list, stream_id)
	)`,
}

// Migrate creates urdr's PostgreSQL tables, persists/verifies shard_count,
// initializes all shard rows.
func (s *database) Migrate(ctx context.Context) error {
	// A migrated database of this version and shard count is found so in
	// one call, so concurrent and repeated Migrate calls are instant.
	ok, err := s.migrated(ctx)
	if ok {
		return nil
	}
	if err != nil {
		// A new database has no meta table.
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "42P01" {
			return err
		}
	}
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
	return nil
}

// migrated reports whether the database has this version's schema, and
// learns the database's identity when it has. A database migrated with
// another number of shards is an error, whatever its version.
func (s *database) migrated(ctx context.Context) (bool, error) {
	meta, err := readMeta(ctx, s.pool)
	if err != nil {
		return false, err
	}
	// A former member can hold imported history outside its local log.
	for _, key := range []string{"partition_cell", "partition_endpoint"} {
		if _, enrolled := meta[key]; enrolled {
			return false, errors.New("postgres: cannot migrate a former cluster member: imported history requires the original cluster")
		}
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
	if version := meta["schema_version"]; version != schemaVersion {
		// The stored positions, epochs and state are written another way.
		return false, fmt.Errorf("postgres: the database has schema version %q and this version of urdr needs %q: create a new database", version, schemaVersion)
	}
	// The database's identity came with the read: the process's first
	// command does not read it.
	found, err := newBinding(meta, s.shards)
	if err != nil {
		return false, err
	}
	if bound := s.bound.Load(); bound != nil {
		if bound.source != found.source {
			return false, errors.New("postgres: cell source changed")
		}
		if bound.Epoch() != found.Epoch() {
			return false, cellatomic.Restored()
		}
	}
	if meta["isolated"] != "" {
		return false, cellatomic.Isolated()
	}
	s.bound.Store(found)
	return true, nil
}

// binding is the identity of a database in one epoch.
type binding struct {
	logposition.Log
	source string
	tokens commandtoken.Issuer
}

func newBinding(meta map[string]string, shards int) (*binding, error) {
	history, err := readEpochs(meta["epochs"])
	if err != nil {
		return nil, err
	}
	history = append(history, logposition.Epoch{ID: meta["epoch"]})
	b := &binding{
		Log:    logposition.New(meta["source_id"], shards, history),
		source: meta["source_id"],
		tokens: commandtoken.NewIssuer(meta["source_id"], meta["epoch"], []byte(meta["token_key"])),
	}
	return b, b.Validate()
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func readMeta(ctx context.Context, db querier) (map[string]string, error) {
	// The rows carry an error of the query.
	rows, _ := db.Query(ctx, `SELECT key, value FROM urdr_meta WHERE key IN ('schema_version', 'shard_count', 'source_id', 'epoch', 'epochs', 'isolated', 'token_key', 'partition_endpoint', 'partition_cell')`, once)
	meta := map[string]string{}
	var key, value string
	_, err := pgx.ForEachRow(rows, []any{&key, &value}, func() error {
		meta[key] = value
		return nil
	})
	return meta, err
}

// schemaTx serializes catalog changes across concurrent application startups.
// READ COMMITTED takes a fresh catalog snapshot after acquiring the lock.
// execDDL runs statements that change the schema as one transaction, after
// the others that do: they are one query, which PostgreSQL runs in order as
// a transaction, in one round trip. The statements take no arguments.
func (s *database) execDDL(ctx context.Context, statements ...string) error {
	_, err := s.pool.Exec(ctx, "SELECT pg_advisory_xact_lock(1970431090)"+statementsApart+strings.Join(statements, statementsApart))
	return err
}

// startStatements are what a database starts with: its number of shards,
// which the first migration decides, the schema's version, the database's
// identity with its first epoch, and the rows of each shard. A database of
// another number of shards keeps its version and its rows.
func (s *database) startStatements() []string {
	shards := strconv.Itoa(s.shards)
	mine := `EXISTS (SELECT 1 FROM urdr_meta WHERE key = 'shard_count' AND value = '` + shards + `')`
	return []string{
		`INSERT INTO urdr_meta (key, value) VALUES ('shard_count', '` + shards + `') ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_meta (key, value) VALUES ('schema_version', '` + schemaVersion + `') ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_meta (key, value) VALUES ('source_id', gen_random_uuid()::TEXT) ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_meta (key, value) VALUES ('epoch', '` + store.NewEpoch() + `') ON CONFLICT (key) DO NOTHING`,
		// The earlier epochs and where a restore ended each of them.
		`INSERT INTO urdr_meta (key, value) VALUES ('epochs', '[]') ON CONFLICT (key) DO NOTHING`,
		// The key signs command tokens. No client may learn it.
		`INSERT INTO urdr_meta (key, value) VALUES ('token_key', gen_random_uuid()::TEXT || gen_random_uuid()::TEXT) ON CONFLICT (key) DO NOTHING`,
		`INSERT INTO urdr_shards (shard, seq) SELECT n, 0 FROM generate_series(0, ` + strconv.Itoa(s.shards-1) + `) AS n WHERE ` + mine + `
			ON CONFLICT (shard) DO NOTHING`,
		`INSERT INTO urdr_emission (shard, version) SELECT shard, ` + strconv.Itoa(emission.FirstVersion) + `
			FROM urdr_shards WHERE ` + mine + ` ON CONFLICT (shard) DO NOTHING`,
		`INSERT INTO urdr_deletions (shard, changes) SELECT shard, 0 FROM urdr_shards WHERE ` + mine + ` ON CONFLICT (shard) DO NOTHING`,
	}
}
