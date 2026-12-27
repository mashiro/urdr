package postgres

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/emission"
)

type cell struct {
	*binding
	*emissionService
	emission  *emissionStore
	db        *database
	nextPurge atomic.Int64
	nextSweep atomic.Int64
}

// NewCell initializes a cell on pool. On success the cell owns the pool.
func NewCell(ctx context.Context, pool *pgxpool.Pool, opts ...Option) (urdr.Cell, error) {
	return bindCell(ctx, newStore(pool, newOptions(opts)))
}

func validName(s string) bool {
	return cellatomic.ValidName(s)
}

func bindCell(ctx context.Context, db *database) (urdr.Cell, error) {
	c := &cell{db: db}
	if err := c.initialize(ctx); err != nil {
		return nil, err
	}
	c.binding = db.bound.Load()
	c.emission = &emissionStore{c: c}
	c.emissionService = emission.NewService(c.emission)
	return c, nil
}

func (c *cell) Close() error { c.db.Close(); return nil }

func (c *cell) Check(ctx context.Context) error {
	var source, epoch string
	err := c.db.pool.QueryRow(ctx, "SELECT s.value,e.value FROM urdr_meta s, urdr_meta e WHERE s.key='source_id' AND e.key='epoch'").Scan(&source, &epoch)
	if err != nil {
		return err
	}
	if source != c.source {
		return cellatomic.SourceMismatch()
	}
	if epoch != c.Epoch() {
		return cellatomic.Restored()
	}
	return nil
}

// inEpoch is for an answer that needs nothing from the database.
func (c *cell) inEpoch(ctx context.Context) error {
	return storageError(c.db.pool.QueryRow(ctx, `SELECT `+c.db.inEpoch()).Scan(new(bool)))
}

// Migrate verifies the binding established at open. App migration still
// seeds subscribers, but does not repeat the schema changes.
func (c *cell) Migrate(ctx context.Context) error {
	ok, err := c.db.migrated(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("postgres: schema changed since open")
	}
	return nil
}

// initialize serializes the first binding with schema changes.
func (c *cell) initialize(ctx context.Context) error {
	if err := c.db.Migrate(ctx); err != nil {
		return err
	}
	// A restore can bring back the counter of a shard without its last events,
	// or the reverse. New events would then take used positions.
	if err := c.db.checkEnds(ctx); err != nil {
		return err
	}
	// Even ADD COLUMN IF NOT EXISTS takes an exclusive table lock.
	var ready bool
	if err := c.db.pool.QueryRow(ctx, `SELECT to_regclass('urdr_cell_state') IS NOT NULL
 AND to_regclass('urdr_processors') IS NOT NULL AND to_regclass('urdr_former_processors') IS NOT NULL AND to_regclass('urdr_waits') IS NOT NULL
 AND ARRAY['contract_id','paused','unstarted','epoch','failed','catch_up','pending_effects','frozen','limit_seq','park_limit','full_since','operator_skips','needs'] <@ ARRAY(
 SELECT attname::text FROM pg_attribute WHERE attrelid = to_regclass('urdr_grants') AND NOT attisdropped)`).Scan(&ready); err != nil || ready {
		return err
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
		// The index of the parked streams (cellstate.Slot). A pull reads the first rows of a
		// group, however many streams wait.
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS urdr_waits (
 shard int2 NOT NULL, name text COLLATE "C" NOT NULL, grp text COLLATE "C" NOT NULL, generation int8 NOT NULL, at timestamptz NOT NULL,
 stream_type text COLLATE "C" NOT NULL, stream_id text COLLATE "C" NOT NULL,
 PRIMARY KEY(shard,name,grp,generation,at,stream_type,stream_id))`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS urdr_processors (
 processing_id text COLLATE "C" PRIMARY KEY, subscriber text COLLATE "C" NOT NULL)`); err != nil {
			return err
		}
		// The subscribers that had a processing ID until a release left its handler
		// out. That release may go, and its handler come back to the events that wait.
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS urdr_former_processors (
 processing_id text COLLATE "C" NOT NULL, subscriber text COLLATE "C" NOT NULL, PRIMARY KEY(processing_id,subscriber))`); err != nil {
			return err
		}
		// Creating grants and importing legacy progress commit together.
		var initialized bool
		if err := tx.QueryRow(ctx, "SELECT to_regclass('urdr_grants') IS NOT NULL").Scan(&initialized); err != nil {
			return err
		}
		if initialized {
			_, err := tx.Exec(ctx, `ALTER TABLE urdr_grants ADD COLUMN IF NOT EXISTS paused boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS unstarted boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS epoch int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS failed boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS contract_id text NOT NULL DEFAULT '',
 ADD COLUMN IF NOT EXISTS handler_version int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS blocked_until timestamptz,
 ADD COLUMN IF NOT EXISTS parked int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS needs jsonb NOT NULL DEFAULT '{}',
 ADD COLUMN IF NOT EXISTS retry_at timestamptz,
 ADD COLUMN IF NOT EXISTS blocked_needs text NOT NULL DEFAULT '',
 ADD COLUMN IF NOT EXISTS shard_turn boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS pending_effects jsonb NOT NULL DEFAULT '{}',
 ADD COLUMN IF NOT EXISTS catch_up jsonb,
 ADD COLUMN IF NOT EXISTS frozen boolean NOT NULL DEFAULT false,
 ADD COLUMN IF NOT EXISTS limit_seq int8,
 ADD COLUMN IF NOT EXISTS park_limit int8 NOT NULL DEFAULT 0,
 ADD COLUMN IF NOT EXISTS full_since timestamptz,
 ADD COLUMN IF NOT EXISTS operator_skips int8 NOT NULL DEFAULT 0`)
			return err
		}
		var legacy bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_commands WHERE key NOT LIKE 'g.%')").Scan(&legacy); err != nil {
			return err
		}
		if legacy {
			return errors.New("postgres: legacy command outcomes cannot be replayed by a Cell")
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE urdr_grants (
 name text NOT NULL, shard int2 NOT NULL, checkpoint int8 NOT NULL DEFAULT 0, start_seq int8 NOT NULL DEFAULT 0,
 paused boolean NOT NULL DEFAULT false, frozen boolean NOT NULL DEFAULT false, unstarted boolean NOT NULL DEFAULT false, epoch int8 NOT NULL DEFAULT 0,
 failed boolean NOT NULL DEFAULT false,
 pending_effects jsonb NOT NULL DEFAULT '{}',
 contract_id text NOT NULL DEFAULT '',
 handler_version int8 NOT NULL DEFAULT 0,
 blocked_until timestamptz, blocked_needs text NOT NULL DEFAULT '', parked int8 NOT NULL DEFAULT 0, needs jsonb NOT NULL DEFAULT '{}', retry_at timestamptz, shard_turn boolean NOT NULL DEFAULT false, catch_up jsonb, limit_seq int8,
 park_limit int8 NOT NULL DEFAULT 0, full_since timestamptz, operator_skips int8 NOT NULL DEFAULT 0,
 grant_id text, end_seq int8, issued_at timestamptz, expires_at timestamptz,
 PRIMARY KEY(name,shard), UNIQUE(grant_id)
 );
 ALTER TABLE urdr_commands ADD CONSTRAINT urdr_cell_command_key CHECK (key LIKE 'c.%' OR key LIKE 'g.%')`); err != nil {
			return err
		}
		return bindLegacyProgress(ctx, tx)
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

func invalidCellRequest() error {
	return connect.NewError(connect.CodeInvalidArgument, "invalid cell request")
}

// purgeOutcomesSQL leaves an expired outcome for another minute
// (cellatomic.ClockSkew). A copy of its command that was in time
// (outcomeClaimSQL) then finds it, also when the copy was slow. The time is
// now(), because PostgreSQL searches no index for the volatile
// clock_timestamp().
const purgeOutcomesSQL = `DELETE FROM urdr_commands WHERE ctid = ANY(ARRAY(
 SELECT ctid FROM urdr_commands WHERE expires_at <= now() - interval '1 minute' AND processing_id IS NULL LIMIT $1 FOR UPDATE SKIP LOCKED))`

// purgeOutcomes bounds cleanup work per call, including unkeyed retries.
func (c *cell) purgeOutcomes(ctx context.Context) {
	now := time.Now()
	next := c.nextPurge.Load()
	if next > now.UnixNano() || !c.nextPurge.CompareAndSwap(next, now.Add(time.Minute).UnixNano()) {
		return
	}
	n, err := c.db.purgeOutcomes(ctx)
	more := err != nil || n == maxPurgedOutcomes
	// However many others there are, the effects get their turn.
	n, err = c.db.purgeEffects(ctx)
	if more || err != nil || n == maxPurgedEffects {
		c.nextPurge.Store(0)
	}
}

// purgeOutcomes removes expired outcomes, except those of effects, and returns
// how many.
func (s *database) purgeOutcomes(ctx context.Context) (n int, err error) {
	err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: "BEGIN; " + searchIndexes}, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, purgeOutcomesSQL+" AND "+s.inEpoch(), maxPurgedOutcomes)
		n = int(result.RowsAffected())
		return err
	})
	return n, err
}

const maxPurgedOutcomes = 4096

const maxPurgedEffects = 512

// expiredEffectsSQL tells how far each subscriber is that has the handler of an
// effect, or had it when a release left it out. Such a handler can come back. A
// subscriber without a lane is no longer in the Cell, and will not ask. The events
// are for the ones on a lane with parked streams.
const expiredEffectsSQL = `WITH c AS MATERIALIZED (SELECT key,event_done,restored,event_shard,event_seq,processing_id FROM urdr_commands
 WHERE expires_at <= now() - interval '1 minute' AND processing_id IS NOT NULL LIMIT $1 FOR UPDATE SKIP LOCKED),
 p AS (SELECT * FROM (SELECT processing_id,subscriber FROM urdr_processors UNION SELECT processing_id,subscriber FROM urdr_former_processors) p
 WHERE EXISTS (SELECT FROM urdr_grants WHERE name=p.subscriber))
 SELECT c.key,c.event_done,c.restored,c.event_shard,coalesce(p.subscriber,''),
 p.subscriber IS NULL OR coalesce(g.checkpoint,0)>=c.event_seq,coalesce(e.stream_type,''),coalesce(e.stream_id,''),coalesce(e.version,0)
 FROM c LEFT JOIN p ON p.processing_id=c.processing_id
 LEFT JOIN urdr_grants g ON g.name=p.subscriber AND g.shard=c.event_shard
 LEFT JOIN urdr_events e ON e.shard=c.event_shard AND e.seq=c.event_seq AND g.parked>0`

// releasableSQL locks the groups of sends that a restore put back for a subscriber
// which is registered later, by processing ID and restore, once there is an owner
// with a lane that the backup did not have. It counts also when its handler is gone
// again, because the purge then still waits for it (expiredEffectsSQL).
const releasableSQL = `SELECT w.processing_id,w.epoch FROM urdr_waiting_groups w WHERE EXISTS (
 SELECT FROM (SELECT processing_id,subscriber FROM urdr_processors UNION ALL SELECT processing_id,subscriber FROM urdr_former_processors) p
 WHERE p.processing_id=w.processing_id AND p.subscriber<>ALL(w.holders) AND EXISTS (SELECT FROM urdr_grants WHERE name=p.subscriber))
 ORDER BY w.processing_id,w.epoch FOR UPDATE OF w SKIP LOCKED`

// releaseSends gives them an end, up to a limit, and they are then like any other
// effect. It returns how many. It reads no send that still waits, so those delay
// nothing, however many there are.
func releaseSends(ctx context.Context, tx pgx.Tx, limit int) (n int, err error) {
	rows, err := tx.Query(ctx, releasableSQL)
	if err != nil {
		return 0, err
	}
	type group struct{ ID, Epoch string }
	groups, err := pgx.CollectRows(rows, pgx.RowToStructByPos[group])
	if err != nil {
		return 0, err
	}
	for _, g := range groups {
		rows, err := tx.Query(ctx, `SELECT key FROM urdr_waiting_sends WHERE processing_id=$1 AND epoch=$2 ORDER BY key LIMIT $3`, g.ID, g.Epoch, limit-n)
		if err != nil {
			return n, err
		}
		keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return n, err
		}
		batch := new(pgx.Batch)
		batch.Queue(`UPDATE urdr_commands SET expires_at=now() WHERE key=ANY($1::text[])`, keys)
		batch.Queue(`DELETE FROM urdr_waiting_sends WHERE processing_id=$1 AND epoch=$2 AND key=ANY($3::text[])`, g.ID, g.Epoch, keys)
		if n += len(keys); n < limit {
			batch.Queue(`DELETE FROM urdr_waiting_groups WHERE processing_id=$1 AND epoch=$2`, g.ID, g.Epoch)
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return n, err
		}
		if n >= limit {
			return n, nil // The next purge goes on.
		}
	}
	return n, nil
}

// searchIndexes has a purge search by index whatever the statistics say, which a
// restore can leave outdated. Its tables can have many rows that it must not read.
const searchIndexes = "SET LOCAL enable_seqscan=off; SET LOCAL enable_bitmapscan=off; SET LOCAL enable_sort=off; "

// purgeEffects removes expired outcomes of effects whose events are done, with the
// records of requests to other applications, and returns how many it looked at. An event can wait for longer than the
// retention, because its stream is parked or its subscriber is paused. The
// Action then sends again, and must find what was decided.
//
// An outcome goes only the second time that its event is found done, after
// cellatomic.EffectGrace. One snapshot is enough, since a handler does not go
// back to an event that it has passed, and the workers never wait for this. One that
// a restore put back stays for good in a Cell without a retention, like those that
// the Cell records itself.
func (s *database) purgeEffects(ctx context.Context) (n int, err error) {
	type effect struct {
		key, subscriber string
		seen, passed    bool
		restored        bool
		event           v.ClusterRecord_builder
		shard           int32
		parked          string
	}
	begin := "BEGIN ISOLATION LEVEL REPEATABLE READ; " + searchIndexes + "SELECT " + s.fenceSQL()
	err = fenced(pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{BeginQuery: begin}, func(tx pgx.Tx) error {
		var err error
		if n, err = releaseSends(ctx, tx, maxPurgedEffects); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, expiredEffectsSQL, maxPurgedEffects)
		if err != nil {
			return err
		}
		effects, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*effect, error) {
			e := new(effect)
			return e, row.Scan(&e.key, &e.seen, &e.restored, &e.shard, &e.subscriber, &e.passed, &e.event.StreamType, &e.event.StreamId, &e.event.Version)
		})
		if err != nil || len(effects) == 0 {
			return err
		}
		var shards []int32
		var keys []string
		for _, e := range effects {
			if e.passed && e.event.Version > 0 {
				e.parked = cellstate.ParkedKey(e.subscriber, store.StreamRef{Type: e.event.StreamType, ID: e.event.StreamId})
				shards, keys = append(shards, e.shard), append(keys, e.parked)
			}
		}
		parked, err := readParked(ctx, tx, shards, keys)
		if err != nil {
			return err
		}
		// An effect has one entry for each subscriber.
		waits, before, kept := map[string]bool{}, map[string]bool{}, map[string]bool{}
		for _, e := range effects {
			waits[e.key] = waits[e.key] || !e.passed || parked[e.parked].Unread(e.event.Build())
			before[e.key], kept[e.key] = e.seen, e.restored && s.retention <= 0
		}
		n = max(n, len(waits))
		var done, seen, waiting, forever []string
		for key, wait := range waits {
			switch {
			case kept[key]:
				forever = append(forever, key)
			case wait:
				waiting = append(waiting, key)
			case before[key]:
				done = append(done, key)
			default:
				seen = append(seen, key)
			}
		}
		open, err := undecidedSends(ctx, tx, done)
		if err != nil {
			return err
		}
		done = slices.DeleteFunc(done, func(key string) bool { return slices.Contains(open, key) })
		waiting = append(waiting, open...)
		batch := new(pgx.Batch)
		batch.Queue(`DELETE FROM urdr_cell_state s USING urdr_commands c WHERE c.key = ANY($1::text[]) AND s.shard=c.event_shard AND s.key=c.send_key`, done)
		batch.Queue(`DELETE FROM urdr_commands WHERE key = ANY($1::text[])`, done)
		const later = `UPDATE urdr_commands SET event_done = $2, restored = false, expires_at = now() + $3::interval WHERE key = ANY($1::text[])`
		batch.Queue(later, seen, true, cellatomic.EffectGrace(s.retention))
		batch.Queue(later, waiting, false, cellatomic.EffectRecheck)
		batch.Queue(`UPDATE urdr_commands SET restored = false, expires_at = NULL WHERE key = ANY($1::text[])`, forever)
		return tx.SendBatch(ctx, batch).Close()
	}))
	return n, err
}

// undecidedSends returns the keys of the outcomes whose request to another
// application has no decision, or a damaged record. An operator needs those.
func undecidedSends(ctx context.Context, tx pgx.Tx, outcomes []string) (open []string, err error) {
	rows, err := tx.Query(ctx, `SELECT c.key,s.key,s.version,s.value FROM urdr_commands c JOIN urdr_cell_state s ON s.shard=c.event_shard AND s.key=c.send_key WHERE c.key = ANY($1::text[])`, outcomes)
	if err != nil {
		return nil, err
	}
	var key string
	var e v.StateEntry_builder
	_, err = pgx.ForEachRow(rows, []any{&key, &e.Key, &e.Version, &e.Value}, func() error {
		if record, err := cellstate.ReadEffect(e.Build()); err != nil || !record.HasDecision() {
			open = append(open, key)
		}
		return nil
	})
	return open, err
}

// readParked returns the entries of parked streams by their keys. A key names the
// subscriber and the stream, and so the shard too.
func readParked(ctx context.Context, tx pgx.Tx, shards []int32, keys []string) (map[string]cellstate.Parks, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `SELECT s.key,s.version,s.value FROM (SELECT DISTINCT * FROM unnest($1::int[],$2::text[]) k(shard,key)) k JOIN urdr_cell_state s USING(shard,key)`, shards, keys)
	if err != nil {
		return nil, err
	}
	out := map[string]cellstate.Parks{}
	var e v.StateEntry_builder
	_, err = pgx.ForEachRow(rows, []any{&e.Key, &e.Version, &e.Value}, func() error {
		parks, err := cellstate.ReadParks([]*v.StateEntry{e.Build()})
		out[e.Key] = parks
		return err
	})
	return out, err
}
