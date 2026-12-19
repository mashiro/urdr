package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// installBuckets runs under the enrollment lock, before the first write.
// Only the founding cell may adopt existing streams. Later owners acquire
// their guards exclusively through a staged handoff, even for empty buckets.
func (p partitionDomain) installBuckets(ctx context.Context, tx pgx.Tx, name, source string) error {
	var occupied bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_streams) OR EXISTS(SELECT FROM urdr_commands) OR EXISTS(SELECT FROM urdr_deleted)`).Scan(&occupied); err != nil {
		return err
	}
	ids, err := p.registerBuckets(ctx, name, source, occupied)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_partitions(stream_type,stream_id,state)
 SELECT $1,id,'active' FROM unnest($2::text[]) id`, p.typ, ids); err != nil {
		return err
	}
	// Use the same immutable expression for lookup, ownership and enumeration.
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
 CREATE FUNCTION urdr_partition_id(id text) RETURNS text IMMUTABLE STRICT PARALLEL SAFE LANGUAGE sql AS $$
 SELECT lpad(mod(get_byte(d,0)*256+get_byte(d,1),%d)::text,5,'0') FROM (SELECT sha256(convert_to(id,'UTF8')) d) h $$;
 CREATE INDEX urdr_streams_bucket ON urdr_streams(urdr_partition_id(stream_id));
 CREATE INDEX urdr_commands_bucket ON urdr_commands(urdr_partition_id(stream_id));
 CREATE INDEX urdr_deleted_bucket ON urdr_deleted(urdr_partition_id(stream_id));`, p.buckets)); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO urdr_meta VALUES('partition_buckets',$1::int::text)`, p.buckets)
	return err
}

func queryIDs(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// exportBucket fences the source before copying. A lost directory commit
// can repeat the export from the retained source without a second writer.
func (c *Cell) exportBucket(ctx context.Context, to pgx.Tx, bucket store.StreamRef, target string, hops int) error {
	return pgx.BeginFunc(ctx, c.local.pool, func(from pgx.Tx) error {
		if _, err := from.Exec(ctx, "SELECT FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2 FOR UPDATE", bucket.Type, bucket.ID); err != nil {
			return err
		}
		var current int
		if err := from.QueryRow(ctx, `SELECT COALESCE((SELECT value::int FROM urdr_meta WHERE key=$1),0)`, "bucket/"+bucket.ID).Scan(&current); err != nil {
			return err
		}
		if current != hops {
			return ErrMoving
		}
		if err := retireGuard(ctx, from, bucket, target); err != nil {
			return err
		}
		// Take a fresh snapshot after draining all writers, including first appends.
		ids, err := queryIDs(ctx, from, `SELECT stream_id FROM urdr_streams WHERE urdr_partition_id(stream_id)=$1
 UNION SELECT stream_id FROM urdr_commands WHERE stream_type<>'' AND urdr_partition_id(stream_id)=$1
 UNION SELECT stream_id FROM urdr_deleted WHERE urdr_partition_id(stream_id)=$1`, bucket.ID)
		if err != nil {
			return err
		}
		return c.copyMembers(ctx, from, to, ids, streamCopy{origin: c.source, outbox: c.cfg.Domain, bucket: bucket.ID})
	})
}

func (c *Cell) copyMembers(ctx context.Context, from, to pgx.Tx, ids []string, path streamCopy) error {
	for _, id := range ids {
		ref := store.StreamRef{Type: c.cfg.StreamType, ID: id}
		shard := store.Shard(ref, c.local.shards)
		if path.outbox != "" {
			if err := checkProgress(ctx, from, ref, shard); err != nil {
				return err
			}
		}
		if err := copyStream(ctx, from, to, ref, shard, path); err != nil {
			return err
		}
	}
	return nil
}

// importBucket stages all streams under one guard. Clear the transfer only
// after the local commit, in the transaction that publishes the new owner.
func (c *Cell) importBucket(ctx context.Context, tx pgx.Tx, ref store.StreamRef, previous string, hops int) error {
	ids, err := queryIDs(ctx, tx, `SELECT stream_id FROM urdr_transfers WHERE domain=$1 AND bucket=$2`, c.cfg.Domain, ref.ID)
	if err != nil {
		return err
	}
	err = pgx.BeginFunc(ctx, c.local.pool, func(to pgx.Tx) error {
		// The generation is local to the bucket. A delayed import must never
		// replace a newer visit, even if it came from the same peer.
		tag, err := to.Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES($1,$2::int::text)
 ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value WHERE urdr_meta.value::int<EXCLUDED.value::int`, "bucket/"+ref.ID, hops)
		if err != nil {
			return err
		}
		peer := fmt.Sprintf("%d/%s", hops, previous)
		if tag.RowsAffected() > 0 {
			if _, err = to.Exec(ctx, `DELETE FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2 AND state='retired'`, ref.Type, ref.ID); err != nil {
				return err
			}
		}
		return stagePartition(ctx, to, ref, peer, func() error {
			for _, table := range []string{"urdr_imports", "urdr_snapshots", "urdr_commands", "urdr_streams", "urdr_deleted"} {
				if _, err := to.Exec(ctx, "DELETE FROM "+table+" WHERE stream_type=$1 AND stream_id=ANY($2::text[])", ref.Type, ids); err != nil {
					return err
				}
			}
			if err := c.copyMembers(ctx, tx, to, ids, streamCopy{inbox: c.cfg.Domain}); err != nil {
				return err
			}
			// The original immutable log still supplies these versions.
			_, err := to.Exec(ctx, `DELETE FROM urdr_imports WHERE origin=$1 AND stream_id=ANY($2::text[])`, c.source, ids)
			return err
		})
	})
	if err != nil {
		return err
	}
	for _, table := range []string{"urdr_transfer_events", "urdr_transfer_commands", "urdr_transfers"} {
		if _, err = tx.Exec(ctx, "DELETE FROM "+table+" WHERE domain=$1 AND stream_id=ANY($2::text[])", c.cfg.Domain, ids); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cell) activateBucket(ctx context.Context, tx pgx.Tx, ref store.StreamRef, previous string, hops int) error {
	// The source is already fenced. Distribute the new owner first.
	// An offline recipient can catch up after its heartbeat expires.
	var pending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_route_queue q JOIN urdr_cells c
 ON c.domain=q.domain AND c.cell=q.recipient WHERE q.domain=$1 AND q.partition_key=$2 AND c.live_until>now())`, c.cfg.Domain, ref.ID).Scan(&pending); err != nil {
		return err
	}
	if pending {
		return pgx.ErrNoRows
	}
	tag, err := c.local.pool.Exec(ctx, `UPDATE urdr_partitions SET state='active' WHERE stream_type=$1 AND stream_id=$2 AND state IN ('staged','active') AND peer=$3`, ref.Type, ref.ID, fmt.Sprintf("%d/%s", hops, previous))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("postgres: missing staged partition")
	}
	return nil
}
