package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// installBuckets runs under the enrollment lock, before the first write.
// Only the founding cell may adopt existing streams. Later owners acquire
// their guards exclusively through a staged handoff, even for empty buckets.
func (p *Partitions) installBuckets(ctx context.Context, tx pgx.Tx, name, source string) error {
	var occupied bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_streams) OR EXISTS(SELECT FROM urdr_commands) OR EXISTS(SELECT FROM urdr_deleted)`).Scan(&occupied); err != nil {
		return err
	}
	if _, err := p.register(ctx, []string{name}, map[string]string{name: source}, occupied); err != nil {
		return err
	}
	// Import only original assignments. A handoff can never grant authority here.
	ids, err := bucketMembers(ctx, p.dir.pool, `SELECT partition_key FROM urdr_routes WHERE domain=$1 AND cell=$2 AND cardinality(visited)=0`, p.domain, name)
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

func bucketMembers(ctx context.Context, tx planReader, query string, args ...any) ([]string, error) {
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (c *Cell) exportBucket(ctx context.Context, from, to pgx.Tx, bucket store.StreamRef, target string) error {
	if err := retireGuard(ctx, from, bucket, target); err != nil {
		return err
	}
	// Take a fresh snapshot after draining all writers, including first appends.
	ids, err := bucketMembers(ctx, from, `SELECT stream_id FROM urdr_streams WHERE urdr_partition_id(stream_id)=$1
 UNION SELECT stream_id FROM urdr_commands WHERE stream_type<>'' AND urdr_partition_id(stream_id)=$1
 UNION SELECT stream_id FROM urdr_deleted WHERE urdr_partition_id(stream_id)=$1`, bucket.ID)
	if err != nil {
		return err
	}
	return c.copyMembers(ctx, from, to, ids, streamCopy{origin: c.source, outbox: c.cfg.Domain, bucket: bucket.ID})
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
