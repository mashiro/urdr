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
	buckets     int
	dir         *Store
	domain, typ string
	cells       map[string]*Store
	cancel      context.CancelFunc
	done        chan struct{}
	workerErr   error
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
	p := &Partitions{dir: dir, domain: domain, typ: streamType, cells: maps.Clone(cells)}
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
	pending, err := p.register(ctx, names, sources, false)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := p.enroll(ctx, name, id, sources[name]); err != nil {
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

// register serializes membership changes on the domain row. The initial set
// establishes a baseline. A later insertion durably requests redistribution,
// even if enrollment or the process stops before a worker starts.
func (p *Partitions) register(ctx context.Context, names []string, sources map[string]string, adoptData bool) ([]string, error) {
	discovery := p.buckets > 0
	var pending []string
	err := pgx.BeginFunc(ctx, p.dir.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO urdr_domains(domain,stream_type,shards,discovery,buckets) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(domain) DO UPDATE SET discovery=EXCLUDED.discovery
 WHERE urdr_domains.stream_type=EXCLUDED.stream_type AND urdr_domains.shards=EXCLUDED.shards
 AND urdr_domains.discovery=EXCLUDED.discovery AND urdr_domains.buckets=EXCLUDED.buckets`, p.domain, p.typ, p.cells[names[0]].shards, discovery, p.buckets)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("postgres: incompatible domain, bucket count, shard count or discovery mode")
		}
		var existing, missing bool
		if err := tx.QueryRow(ctx, `SELECT count(*)>0,count(*) FILTER (WHERE NOT (cell=ANY($2)))>0
 FROM urdr_cells WHERE domain=$1`, p.domain, names).Scan(&existing, &missing); err != nil {
			return err
		}
		if existing && adoptData {
			// A founder may be retrying after registration committed but local setup failed.
			var founder bool
			if err := tx.QueryRow(ctx, `SELECT count(*)=$3 FROM urdr_routes WHERE domain=$1 AND cell=$2 AND cardinality(visited)=0`, p.domain, names[0], p.buckets).Scan(&founder); err != nil {
				return err
			}
			if !founder {
				return errors.New("postgres: added cells must be empty")
			}
		}
		if discovery && !existing {
			var occupied bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_routes WHERE domain=$1)`, p.domain).Scan(&occupied); err != nil {
				return err
			}
			if occupied {
				return errors.New("postgres: bucket routing requires a fresh domain")
			}
			if _, err := tx.Exec(ctx, `INSERT INTO urdr_routes(domain,partition_key,cell)
 SELECT $1,lpad(i::text,5,'0'),$2 FROM generate_series(0,$3::int-1) i`, p.domain, names[0], p.buckets); err != nil {
				return err
			}
		}
		for _, name := range names {
			var requested bool
			err := tx.QueryRow(ctx, `INSERT INTO urdr_cells(domain,cell,stream_type,source_id,rebalance)
 VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(domain,cell) DO UPDATE SET source_id=EXCLUDED.source_id
 WHERE urdr_cells.source_id=EXCLUDED.source_id AND urdr_cells.stream_type=EXCLUDED.stream_type
 RETURNING rebalance`, p.domain, name, p.typ, sources[name], existing).Scan(&requested)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("postgres: identity changed for cell %q", name)
			}
			if err != nil {
				return err
			}
			if discovery {
				if err := seedRoutes(ctx, tx, p.domain, name); err != nil {
					return err
				}
			}
			if requested && !missing {
				pending = append(pending, name)
			}
		}
		return nil
	})
	return pending, err
}

func partitionSource(ctx context.Context, s *Store) (string, error) {
	ok, err := s.migrated(ctx)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errors.New("postgres: migrate the directory and cells before enrollment")
	}
	return s.Source(ctx)
}

// A write holds a shared row lock through commit. Moving a partition takes
// the conflicting lock before reading history. Even a transaction using an
// older SERIALIZABLE snapshot must abort if the guard has since changed.
const fences = `
CREATE INDEX urdr_commands_stream ON urdr_commands(stream_type,stream_id);
CREATE FUNCTION urdr_check_owner() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE typ text; id text;
BEGIN
 IF TG_TABLE_NAME IN ('urdr_unique','urdr_schedule','urdr_timers') THEN
  RAISE EXCEPTION 'urdr: unique claims and scheduling require a separate domain';
 END IF;
 IF TG_OP='DELETE' THEN
  typ:=OLD.stream_type; id:=OLD.stream_id;
 ELSE
  typ:=NEW.stream_type; id:=NEW.stream_id;
 END IF;
 IF TG_TABLE_NAME='urdr_commands' THEN
  IF NEW.second_type<>'' THEN RAISE EXCEPTION 'urdr: two-stream outcomes cannot move independently'; END IF;
  IF typ='' THEN RETURN NEW; END IF;
 END IF;
 PERFORM 1 FROM urdr_partitions WHERE stream_type=typ AND stream_id=urdr_partition_id(id) AND state='active' FOR SHARE;
 IF NOT FOUND THEN RAISE EXCEPTION 'urdr: partition %/% is fenced',typ,id USING ERRCODE='UR001'; END IF;
 IF TG_OP='DELETE' THEN RETURN OLD; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE OR DELETE ON urdr_streams FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_commands FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_deleted FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_unique FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_schedule FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();
CREATE TRIGGER urdr_ownership BEFORE INSERT OR UPDATE ON urdr_timers FOR EACH ROW EXECUTE FUNCTION urdr_check_owner();`

func (p *Partitions) enroll(ctx context.Context, name, directory, source string) error {
	cell := p.cells[name]
	return pgx.BeginFunc(ctx, cell.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(1970431090)`); err != nil {
			return err
		}
		var same bool
		err := tx.QueryRow(ctx, `SELECT value=json_build_array($1::text,$2::text,$3::text,$4::text)::text AND COALESCE((SELECT value::int FROM urdr_meta WHERE key='partition_buckets'),0)=$5 FROM urdr_meta WHERE key='partition_cell'`, directory, p.domain, p.typ, name, p.buckets).Scan(&same)
		if err == nil {
			if !same {
				return errors.New("database already belongs to another cell or bucket layout")
			}
			if p.buckets > 0 {
				// Never recreate missing directory state from one member's local database.
				var valid bool
				if err := p.dir.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_cells c JOIN urdr_domains d USING(domain)
 WHERE domain=$1 AND cell=$2 AND source_id=$3 AND d.buckets=$4 AND d.discovery AND d.stream_type=$5 AND d.shards=$6)`, p.domain, name, source, p.buckets, p.typ, cell.shards).Scan(&valid); err != nil {
					return err
				}
				if !valid {
					return errors.New("postgres: directory does not match enrolled cell")
				}
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE urdr_streams,urdr_commands,urdr_deleted,urdr_unique,urdr_schedule,urdr_timers IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		var incompatible bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_unique) OR EXISTS(SELECT FROM urdr_schedule)
   OR EXISTS(SELECT FROM urdr_timers) OR EXISTS(SELECT FROM urdr_streams WHERE stream_type<>$1)
   OR EXISTS(SELECT FROM urdr_commands WHERE stream_type<>$1 OR second_type<>'')
   OR EXISTS(SELECT FROM urdr_deleted WHERE stream_type<>$1)`, p.typ).Scan(&incompatible); err != nil {
			return err
		}
		if incompatible {
			return errors.New("requires a dedicated stream type without unique claims, schedules, timers or two-stream outcomes")
		}
		if p.buckets > 0 {
			if err := p.installBuckets(ctx, tx, name, source); err != nil {
				return err
			}
		} else if err := p.installKeys(ctx, tx, name); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, fences); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO urdr_meta VALUES('partition_cell',json_build_array($1::text,$2::text,$3::text,$4::text)::text)`, directory, p.domain, p.typ, name)
		return err
	})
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

func (p *Partitions) installKeys(ctx context.Context, tx pgx.Tx, name string) error {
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
