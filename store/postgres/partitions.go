package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
)

// Partitions is a routing.MutableDirectory for dedicated single-stream-type
// cells. A stream ID is a partition key. Use the same cell IDs on every host.
type Partitions struct {
	partitionDomain
	cells     map[string]*Store
	cancel    context.CancelFunc
	done      chan struct{}
	workerErr error
}

// ErrMoving means neither endpoint can safely serve this key yet.
var ErrMoving = errors.New("postgres: partition handoff in progress")

// PartitionOption configures how a router handles new cells.
type PartitionOption func(*partitionOptions)

type partitionOptions struct{ auto bool }

// WithAutoRebalance controls whether this process runs pending cell expansions.
// The default is true. Disable during a staged rollout until all routers know the new cells.
func WithAutoRebalance(enabled bool) PartitionOption {
	return func(o *partitionOptions) { o.auto = enabled }
}

// OpenPartitions enrolls dedicated cells, installing database write fences.
// Quiesce existing cells for initial enrollment. Subsequent opens validate
// identities and automatically redistribute keys to added cells in the background.
// Migrate all stores first. Pass a service lifetime context and call Close on shutdown.
func OpenPartitions(ctx context.Context, dir *Store, domain, streamType string, cells map[string]*Store, opts ...PartitionOption) (*Partitions, error) {
	if dir == nil || domain == "" || streamType == "" || len(cells) == 0 {
		return nil, errors.New("postgres: directory, domain, stream type and cells required")
	}
	id, err := partitionSource(ctx, dir)
	if err != nil {
		return nil, err
	}
	sources := make(map[string]string)
	seen := map[string]bool{id: true}
	names := slices.Sorted(maps.Keys(cells))
	for _, name := range names {
		if cells[name] == nil || name == "" || cells[name].shards != cells[names[0]].shards {
			return nil, errors.New("postgres: named cells with equal shard counts required")
		}
		cell := cells[name]
		source, err := partitionSource(ctx, cell)
		if err != nil {
			return nil, err
		}
		if seen[source] {
			return nil, errors.New("postgres: directory and cells need distinct databases")
		}
		seen[source] = true
		sources[name] = source
	}
	layout := partitionDomain{dir: dir, domain: domain, typ: streamType, shards: cells[names[0]].shards}
	p := &Partitions{partitionDomain: layout, cells: maps.Clone(cells)}
	pending, err := p.registerMap(ctx, names, sources)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := p.enroll(ctx, cells[name], name, id, sources[name]); err != nil {
			return nil, fmt.Errorf("postgres: enroll %s: %w", name, err)
		}
	}
	cfg := partitionOptions{auto: true}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.auto && len(pending) > 0 {
		p.startRebalance(ctx, pending)
	}
	return p, nil
}

// registerMap schedules expansion only for routers that know every member.
func (p *Partitions) registerMap(ctx context.Context, names []string, sources map[string]string) ([]string, error) {
	var pending []string
	err := pgx.BeginFunc(ctx, p.dir.pool, func(tx pgx.Tx) error {
		if err := p.lockDomain(ctx, tx); err != nil {
			return err
		}
		var existing, missing bool
		if err := tx.QueryRow(ctx, `SELECT count(*)>0,count(*) FILTER (WHERE NOT (cell=ANY($2)))>0
 FROM urdr_cells WHERE domain=$1`, p.domain, names).Scan(&existing, &missing); err != nil {
			return err
		}

		for _, name := range names {
			requested, err := p.registerMember(ctx, tx, name, sources[name], existing)
			if err != nil {
				return err
			}
			if requested && !missing {
				pending = append(pending, name)
			}
		}
		return nil
	})
	return pending, err
}

// CurrentRoute validates a cached owner locally, without contacting the directory.
func (p *Partitions) CurrentRoute(ctx context.Context, domain, key, cell string) (bool, error) {
	if domain != p.domain || p.cells[cell] == nil {
		return false, errors.New("postgres: invalid domain or cell")
	}
	var active bool
	err := p.cells[cell].pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2 AND state='active')`, p.typ, key).Scan(&active)
	return active, err
}

// ResolveRoute grants a fresh key only on its assigned owner. Retired or
// staged guards cannot be overwritten, even by a delayed first resolution.
func (p *Partitions) ResolveRoute(ctx context.Context, domain, key, candidate string) (string, error) {
	if domain != p.domain || p.cells[candidate] == nil {
		return "", errors.New("postgres: invalid domain or candidate")
	}
	owner, err := p.dir.ResolveRoute(ctx, domain, key, candidate)
	if err != nil {
		return "", err
	}
	cell := p.cells[owner]
	if cell == nil {
		return "", fmt.Errorf("postgres: missing owner %s", owner)
	}
	if _, err = cell.pool.Exec(ctx, `INSERT INTO urdr_partitions(stream_type,stream_id,state) VALUES($1,$2,'active') ON CONFLICT DO NOTHING`, p.typ, key); err != nil {
		return "", err
	}
	ok, err := p.CurrentRoute(ctx, domain, key, owner)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", ErrMoving
	}
	return owner, nil
}

func (p partitionDomain) installKeys(ctx context.Context, tx pgx.Tx, name string) error {
	rows, err := tx.Query(ctx, `SELECT stream_id FROM urdr_streams UNION SELECT stream_id FROM urdr_commands UNION SELECT stream_id FROM urdr_deleted`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return err
		}
		owner, err := p.dir.ResolveRoute(ctx, p.domain, key, name)
		if err != nil {
			return err
		}
		if owner != name {
			return fmt.Errorf("key %q already belongs to %q", key, owner)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_partitions SELECT $1,stream_id,'active','' FROM (
   SELECT stream_id FROM urdr_streams UNION SELECT stream_id FROM urdr_commands UNION SELECT stream_id FROM urdr_deleted) ids`, p.typ); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `CREATE FUNCTION urdr_partition_id(text) RETURNS text IMMUTABLE LANGUAGE sql AS $$ SELECT $1 $$`)
	return err
}
