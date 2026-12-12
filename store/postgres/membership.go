package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// partitionDomain describes the immutable routing layout shared by all
// members. Explicit maps use stream IDs directly and have zero buckets.
type partitionDomain struct {
	dir             *Store
	domain, typ     string
	shards, buckets int
	storage         bool
}

// lockDomain serializes membership changes until the directory transaction ends.
func (p partitionDomain) lockDomain(ctx context.Context, tx pgx.Tx) error {
	tag, err := tx.Exec(ctx, `INSERT INTO urdr_domains(domain,stream_type,shards,discovery,buckets,storage) VALUES($1,$2,$3,$4,$5,$6)
 ON CONFLICT(domain) DO UPDATE SET discovery=EXCLUDED.discovery
 WHERE urdr_domains.stream_type=EXCLUDED.stream_type AND urdr_domains.shards=EXCLUDED.shards
 AND urdr_domains.storage=EXCLUDED.storage AND urdr_domains.discovery=EXCLUDED.discovery AND urdr_domains.buckets=EXCLUDED.buckets`, p.domain, p.typ, p.shards, p.buckets > 0, p.buckets, p.storage)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("postgres: incompatible domain, bucket count, shard count or discovery mode")
	}
	return nil
}

// registerMember preserves pending work across retries. Only a new member
// of an existing domain requests redistribution.
func (p partitionDomain) registerMember(ctx context.Context, tx pgx.Tx, name, source string, existing bool) (bool, error) {
	var requested bool
	err := tx.QueryRow(ctx, `INSERT INTO urdr_cells(domain,cell,stream_type,source_id,rebalance)
 VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(domain,cell) DO UPDATE SET source_id=EXCLUDED.source_id
 WHERE urdr_cells.source_id=EXCLUDED.source_id AND urdr_cells.stream_type=EXCLUDED.stream_type
 RETURNING rebalance`, p.domain, name, p.typ, source, existing).Scan(&requested)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, fmt.Errorf("postgres: identity changed for cell %q", name)
	}
	return requested, err
}

// registerBuckets returns only original assignments. Later owners acquire
// their guards through a handoff, including for empty buckets.
func (p partitionDomain) registerBuckets(ctx context.Context, name, source string, occupied bool) ([]string, error) {
	var ids []string
	err := pgx.BeginFunc(ctx, p.dir.pool, func(tx pgx.Tx) error {
		if err := p.lockDomain(ctx, tx); err != nil {
			return err
		}
		var existing bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_cells WHERE domain=$1)`, p.domain).Scan(&existing); err != nil {
			return err
		}
		if !existing {
			var hasRoutes bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_routes WHERE domain=$1)`, p.domain).Scan(&hasRoutes); err != nil {
				return err
			}
			if hasRoutes {
				return errors.New("postgres: bucket routing requires a fresh domain")
			}
			if _, err := tx.Exec(ctx, `INSERT INTO urdr_routes(domain,partition_key,cell)
 SELECT $1,lpad(i::text,5,'0'),$2 FROM generate_series(0,$3::int-1) i`, p.domain, name, p.buckets); err != nil {
				return err
			}
		}

		var err error
		ids, err = queryIDs(ctx, tx, `SELECT partition_key FROM urdr_routes WHERE domain=$1 AND cell=$2 AND cardinality(visited)=0`, p.domain, name)
		if err != nil {
			return err
		}
		// A founder retrying after a lost local commit still owns every bucket.
		if occupied && len(ids) != p.buckets {
			return errors.New("postgres: added cells must be empty")
		}
		if _, err := p.registerMember(ctx, tx, name, source, existing); err != nil {
			return err
		}
		return seedRoutes(ctx, tx, p.domain, name)
	})
	return ids, err
}

func (p partitionDomain) verifyMember(ctx context.Context, name, source string) error {
	// Never recreate missing directory state from one member's local database.
	var valid bool
	if err := p.dir.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_cells c JOIN urdr_domains d USING(domain)
 WHERE domain=$1 AND cell=$2 AND source_id=$3 AND d.buckets=$4 AND d.discovery AND d.stream_type=$5 AND d.shards=$6 AND d.storage=$7)`, p.domain, name, source, p.buckets, p.typ, p.shards, p.storage).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return errors.New("postgres: directory does not match enrolled cell")
	}
	return nil
}
