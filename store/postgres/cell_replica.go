package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// A directory transaction publishes buckets, planned cutovers and address changes.
// The shared domain lock orders publication against the initial snapshot.
// A changed receipt prevents an older consumer from deleting a newer update.
// The empty key signals a membership change. Routing keys are nonempty.
const routePublication = `
CREATE OR REPLACE FUNCTION urdr_queue_route() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE k text := '';
BEGIN
 IF TG_TABLE_NAME='urdr_routes' THEN
  IF NEW.phase NOT IN ('','activate') THEN RETURN NEW; END IF;
  IF TG_OP='UPDATE' AND OLD.phase='activate' THEN RETURN NEW; END IF;
  k:=NEW.partition_key;
  PERFORM FROM urdr_domains WHERE domain=NEW.domain AND discovery FOR SHARE;
  IF NOT FOUND THEN RETURN NEW; END IF;
 END IF;
 INSERT INTO urdr_route_queue(domain,recipient,partition_key)
 SELECT domain,cell,k FROM urdr_cells WHERE domain=NEW.domain AND seeded ORDER BY cell
 ON CONFLICT(domain,recipient,partition_key) DO UPDATE SET receipt=EXCLUDED.receipt;
 PERFORM pg_notify('urdr_routes_changed','');
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER urdr_publish_route AFTER INSERT OR UPDATE OF phase ON urdr_routes
 FOR EACH ROW EXECUTE FUNCTION urdr_queue_route();
CREATE OR REPLACE TRIGGER urdr_publish_peer AFTER UPDATE OF endpoint ON urdr_cells
 FOR EACH ROW WHEN (NEW.endpoint IS DISTINCT FROM OLD.endpoint) EXECUTE FUNCTION urdr_queue_route()`

// seedRoutes runs once per member while registration owns the domain lock.
func seedRoutes(ctx context.Context, tx pgx.Tx, domain, name string) error {
	tag, err := tx.Exec(ctx, `UPDATE urdr_cells SET seeded=true WHERE domain=$1 AND cell=$2 AND NOT seeded`, domain, name)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO urdr_route_queue(domain,recipient,partition_key)
 SELECT domain,$2,partition_key FROM urdr_routes WHERE domain=$1
 UNION ALL SELECT $1,$2,'' ON CONFLICT DO NOTHING`, domain, name)
	return err
}

// syncRoutes commits local routing hints before acknowledging the batch.
// Later moves have strictly more former owners. A delayed worker can never
// restore an older route or service address, even after losing its connection.
func (c *Cell) syncRoutes(ctx context.Context) (bool, error) {
	const batch = 512
	d, n := c.cfg.Domain, c.cfg.Name
	rows, err := c.dir.pool.Query(ctx, `SELECT q.partition_key,q.receipt::text,COALESCE(r.cell,''),COALESCE(cardinality(r.visited),0)
 FROM urdr_route_queue q LEFT JOIN urdr_routes r USING(domain,partition_key)
 WHERE q.domain=$1 AND q.recipient=$2 ORDER BY q.partition_key LIMIT $3`, d, n, batch)
	if err != nil {
		return false, err
	}
	var keys, receipts, owners []string
	var hops []int32
	var key, receipt, owner string
	var hop int32
	_, err = pgx.ForEachRow(rows, []any{&key, &receipt, &owner, &hop}, func() error {
		keys = append(keys, key)
		receipts = append(receipts, receipt)
		owners = append(owners, owner)
		hops = append(hops, hop)
		return nil
	})
	if err != nil {
		return false, err
	}
	if len(keys) == 0 {
		return false, c.renewMember(ctx)
	}
	peers, err := c.dir.pool.Query(ctx, `SELECT cell,endpoint,address_version FROM urdr_cells WHERE domain=$1 AND endpoint<>''`, d)
	if err != nil {
		return false, err
	}
	var names, urls []string
	var versions []int64
	var name, address string
	var version int64
	_, err = pgx.ForEachRow(peers, []any{&name, &address, &version}, func() error {
		names = append(names, name)
		urls = append(urls, address)
		versions = append(versions, version)
		return nil
	})
	if err != nil {
		return false, err
	}
	err = pgx.BeginFunc(ctx, c.local.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO urdr_peer_replica(cell,endpoint,address_version)
 SELECT * FROM unnest($1::text[],$2::text[],$3::bigint[]) ORDER BY 1
 ON CONFLICT(cell) DO UPDATE SET endpoint=EXCLUDED.endpoint,address_version=EXCLUDED.address_version
 WHERE urdr_peer_replica.address_version<EXCLUDED.address_version`, names, urls, versions); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO urdr_route_replica(partition_key,owner,hops)
 SELECT * FROM unnest($1::text[],$2::text[],$3::int[]) AS u(k,o,h) WHERE k<>'' AND o<>'' ORDER BY k
 ON CONFLICT(partition_key) DO UPDATE SET owner=EXCLUDED.owner,hops=EXCLUDED.hops
 WHERE urdr_route_replica.hops<EXCLUDED.hops`, keys, owners, hops)
		// Other processes can consume the queue. Invalidate their in-memory
		// snapshots in the same local transaction as the routing change.
		if err == nil && tag.RowsAffected() > 0 && c.cfg.Endpoint == "" {
			_, err = tx.Exec(ctx, `INSERT INTO urdr_meta VALUES('route_revision',gen_random_uuid()::text)
 ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`)
		}
		return err
	})
	if err != nil {
		return false, err
	}
	_, err = c.dir.pool.Exec(ctx, `DELETE FROM urdr_route_queue q USING unnest($3::text[],$4::text[]) u(k,id)
 WHERE q.domain=$1 AND q.recipient=$2 AND q.partition_key=u.k AND q.receipt=u.id::uuid`, d, n, keys, receipts)
	if err != nil {
		return false, err
	}
	return len(keys) == batch, c.renewMember(ctx)
}

// renewMember affects which acknowledgements a move waits
// for. Expiry never revokes a grant. Only the sync worker renews membership.
func (c *Cell) renewMember(ctx context.Context) error {
	if time.Since(c.renewed) < 2*time.Second {
		return nil
	}
	if err := c.local.pool.Ping(ctx); err != nil {
		return err
	}
	_, err := c.dir.pool.Exec(ctx, `UPDATE urdr_cells SET live_until=now()+interval '10 seconds' WHERE domain=$1 AND cell=$2 AND source_id=$3`, c.cfg.Domain, c.cfg.Name, c.source)
	if err == nil {
		c.renewed = time.Now()
	}
	return err
}

// waitPublished gives live peers time to catch up. A failed peer cannot hold
// up the owner indefinitely. The queue survives an unavailable recipient.
func (c *Cell) waitPublished(ctx context.Context, key *string) error {
	wait, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	for {
		var pending bool
		err := c.dir.pool.QueryRow(wait, `SELECT EXISTS(SELECT FROM urdr_route_queue q JOIN urdr_cells c
 ON c.domain=q.domain AND c.cell=q.recipient WHERE q.domain=$1 AND ($2::text IS NULL OR partition_key=$2)
 AND c.live_until>now())`, c.cfg.Domain, key).Scan(&pending)
		if errors.Is(wait.Err(), context.DeadlineExceeded) {
			return ctx.Err()
		}
		if err != nil || !pending {
			return err
		}
		if !sleepJitter(wait, 3*time.Millisecond) {
			return ctx.Err()
		}
	}
}

// resumeCell can serve durable routes during a directory outage. It cannot
// enroll a fresh database or change a name, stream type or service address.
func resumeCell(ctx, lifetime context.Context, dir, local *Store, cfg CellConfig, source string, cause error) (*Cell, error) {
	var identity string
	err := local.pool.QueryRow(ctx, `SELECT value::json->>0 FROM urdr_meta
 WHERE key='partition_cell' AND value::json->>1=$1 AND value::json->>2=$2 AND value::json->>3=$3
 AND EXISTS(SELECT FROM urdr_meta WHERE key='partition_endpoint' AND value=$4)
 AND EXISTS(SELECT FROM urdr_meta WHERE key='partition_buckets' AND value=$5::int::text)
 AND (SELECT count(*) FROM urdr_route_replica)=$5::int
 AND ($4='' OR EXISTS(SELECT FROM urdr_peer_replica WHERE cell=$3 AND endpoint=$4))`,
		cfg.Domain, cfg.StreamType, cfg.Name, cfg.Endpoint, cfg.Buckets).Scan(&identity)
	if err != nil || identity == "" {
		return nil, cause
	}
	c, worker := newCell(lifetime, dir, local, cfg, source, identity)
	c.offline.Store(true)
	go func() {
		for worker.Err() == nil {
			id, err := partitionSource(worker, dir)
			if err == nil && id == identity {
				var verified bool
				err = dir.pool.QueryRow(worker, `SELECT EXISTS(SELECT FROM urdr_cells WHERE domain=$1 AND cell=$2 AND source_id=$3 AND endpoint=$4)`, cfg.Domain, cfg.Name, source, cfg.Endpoint).Scan(&verified)
				if err == nil && verified {
					c.offline.Store(false)
					c.run(worker)
					return
				}
			}
			if !sleepJitter(worker, time.Second) {
				break
			}
		}
		close(c.stopped)
	}()
	return c, nil
}
