package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/mashiro/urdr/internal/cellatomic"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/logposition"
)

type cell struct {
	logposition.Log
	db        *database
	source    string
	types     []string
	nextPurge atomic.Int64
	nextSweep atomic.Int64
}

// OpenCell opens a dedicated pool and initializes one log serving streamTypes.
// The caller closes the returned cell.
func OpenCell(ctx context.Context, connString string, streamTypes []string, opts ...Option) (urdr.Cell, error) {
	db, err := openDatabase(ctx, connString, opts...)
	if err != nil {
		return nil, err
	}
	c, err := bindCell(ctx, db, streamTypes)
	if err != nil {
		db.Close()
		return nil, err
	}
	return c, nil
}

// NewCell initializes a cell on pool. On success the cell owns the pool.
func NewCell(ctx context.Context, pool *pgxpool.Pool, streamTypes []string, opts ...Option) (urdr.Cell, error) {
	return bindCell(ctx, newStore(pool, newOptions(opts)), streamTypes)
}

func validName(s string) bool {
	return cellatomic.ValidName(s)
}

func bindCell(ctx context.Context, db *database, streamTypes []string) (urdr.Cell, error) {
	types := slices.Clone(streamTypes)
	slices.Sort(types)
	if len(types) == 0 {
		return nil, errors.New("postgres: cell requires stream types")
	}
	for i, typ := range types {
		if !validName(typ) || i > 0 && types[i-1] == typ {
			return nil, errors.New("postgres: invalid or duplicate stream type")
		}
	}

	c := &cell{db: db, types: types}
	if err := c.Migrate(ctx); err != nil {
		return nil, err
	}
	c.source = *db.source.Load()
	c.Log = logposition.Sequence(c.source, db.shards)
	return c, nil
}

func (c *cell) Close() error          { c.db.Close(); return nil }
func (c *cell) StreamTypes() []string { return slices.Clone(c.types) }

func (c *cell) Check(ctx context.Context) error {
	var source, types string
	err := c.db.pool.QueryRow(ctx, `SELECT s.value,t.value FROM urdr_meta s, urdr_meta t WHERE s.key='source_id' AND t.key='cell_types'`).Scan(&source, &types)
	if err != nil {
		return err
	}
	if source != c.source || types != c.typeConfig() {
		return errors.New("postgres: cell binding changed")
	}
	return nil
}

func (c *cell) typeConfig() string {
	data, _ := json.Marshal(c.types)
	return string(data)
}

// Migrate serializes the first binding with schema changes. Legacy command
// keys are global and cannot safely be replayed as per-stream decisions.
func (c *cell) Migrate(ctx context.Context) error {
	if err := c.db.Migrate(ctx); err != nil {
		return err
	}
	if c.source != "" && *c.db.source.Load() != c.source {
		return errors.New("postgres: cell source changed")
	}
	return pgx.BeginFunc(ctx, c.db.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(1970431090)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS urdr_cell_state (
 shard int2 NOT NULL, key text COLLATE "C" NOT NULL, version int8 NOT NULL, value bytea,
 PRIMARY KEY(shard,key))`); err != nil {
			return err
		}
		var current string
		err := tx.QueryRow(ctx, "SELECT value FROM urdr_meta WHERE key='cell_types'").Scan(&current)
		if err == nil {
			if current != c.typeConfig() {
				return errors.New("postgres: cell stream types do not match the database")
			}
			_, err = tx.Exec(ctx, `ALTER TABLE urdr_grants ADD COLUMN IF NOT EXISTS paused boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS unstarted boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS epoch int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS failed boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS skips int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS retried int8 NOT NULL DEFAULT 0`)
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var legacy, unknown bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_commands WHERE key NOT LIKE 'g.%'),
 EXISTS(SELECT FROM urdr_streams WHERE NOT (stream_type=ANY($1::text[])))`, c.types).Scan(&legacy, &unknown); err != nil {
			return err
		}
		if legacy {
			return errors.New("postgres: legacy command outcomes cannot be replayed by a Cell")
		}
		if unknown {
			return errors.New("postgres: cell configuration omits stored stream types")
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE urdr_grants (
 name text NOT NULL, shard int2 NOT NULL, checkpoint int8 NOT NULL DEFAULT 0,
 paused boolean NOT NULL DEFAULT false, unstarted boolean NOT NULL DEFAULT false, epoch int8 NOT NULL DEFAULT 0,
 failed boolean NOT NULL DEFAULT false, skips int8 NOT NULL DEFAULT 0, retried int8 NOT NULL DEFAULT 0,
 grant_id text, end_seq int8, issued_at timestamptz, expires_at timestamptz,
 PRIMARY KEY(name,shard), UNIQUE(grant_id)
 );
 ALTER TABLE urdr_commands ADD CONSTRAINT urdr_cell_command_key CHECK (key LIKE 'c.%' OR key LIKE 'g.%')`); err != nil {
			return err
		}
		if err := bindLegacyProgress(ctx, tx); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES('cell_types',$1)`, c.typeConfig())
		return err
	})
}

// bindLegacyProgress runs only on the first binding. Existing subscriber
// positions and pauses are compatible. Refuse any other durable work that
// the Cell would otherwise leave invisible. Never drop a legacy table.
func bindLegacyProgress(ctx context.Context, tx pgx.Tx) error {
	names := []string{"urdr_steps", "urdr_schedule", "urdr_timers", "urdr_failures", "urdr_skipped", "urdr_requests", "urdr_followers", "urdr_paused"}
	var present []string
	if err := tx.QueryRow(ctx, `SELECT ARRAY(SELECT name FROM unnest($1::text[]) name WHERE to_regclass(name) IS NOT NULL)`, names).Scan(&present); err != nil {
		return err
	}
	for _, name := range present {
		if name == "urdr_followers" || name == "urdr_paused" {
			continue
		}
		var work bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+pgx.Identifier{name}.Sanitize()+")").Scan(&work); err != nil {
			return err
		}
		if work {
			return errors.New("postgres: legacy reactor state cannot be opened by a Cell")
		}
	}
	if slices.Contains(present, "urdr_followers") {
		if _, err := tx.Exec(ctx, `INSERT INTO urdr_grants(name,shard,checkpoint)
 SELECT n.name,s.shard,coalesce(f.seq,0) FROM (SELECT DISTINCT name FROM urdr_followers) n
 CROSS JOIN urdr_shards s LEFT JOIN urdr_followers f ON f.name=n.name AND f.shard=s.shard`); err != nil {
			return err
		}
	}
	if slices.Contains(present, "urdr_paused") {
		_, err := tx.Exec(ctx, `INSERT INTO urdr_grants(name,shard,paused)
 SELECT p.name,s.shard,true FROM urdr_paused p CROSS JOIN urdr_shards s
 ON CONFLICT(name,shard) DO UPDATE SET paused=true`)
		return err
	}
	return nil
}

func (c *cell) accepts(typ, id string) bool {
	_, ok := slices.BinarySearch(c.types, typ)
	return ok && validName(id)
}

func invalidCellRequest() error {
	return connect.NewError(connect.CodeInvalidArgument, "invalid cell request")
}

// purgeOutcomes bounds cleanup work per call, including unkeyed retries.
func (c *cell) purgeOutcomes(ctx context.Context) {
	now := time.Now()
	next := c.nextPurge.Load()
	if next > now.UnixNano() || !c.nextPurge.CompareAndSwap(next, now.Add(time.Minute).UnixNano()) {
		return
	}
	result, err := c.db.pool.Exec(ctx, `DELETE FROM urdr_commands WHERE ctid IN (
 SELECT ctid FROM urdr_commands WHERE (key LIKE 'g.%' AND recorded_at < $2)
 OR (key LIKE 'c.%' AND recorded_at < $1) LIMIT 4096 FOR UPDATE SKIP LOCKED)`, outcomeCutoff(c.db.retention), outcomeCutoff(c.retention(true)))
	if err != nil || result.RowsAffected() == 4096 {
		c.nextPurge.Store(0)
	}
}
