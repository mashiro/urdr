package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

// ErrDirectoryUnavailable indicates that a restarted cell has not verified
// its directory yet. Previously replicated routes remain usable.
var ErrDirectoryUnavailable = errors.New("postgres: directory unavailable")

// CellConfig describes just the local member. Endpoint is a stable service
// URL shared by all replicas of this cell, never a database connection string.
type CellConfig struct {
	Domain, StreamType string
	Name, Endpoint     string
}

// Cell discovers service addresses through a shared directory. Only the local
// store and directory are accessible to its background workers.
type Cell struct {
	renewed                          time.Time
	offline                          atomic.Bool
	cfg                              CellConfig
	dir, local                       *Store
	source                           string
	cancel                           context.CancelFunc
	stopped                          chan struct{}
	ownsPools                        bool
	grantWake, moveWake, replicaWake chan struct{}
}

// JoinCell enrolls a local database and advertises its endpoint after enrollment.
// Use a service lifetime context. All replicas must advertise the same endpoint.
func JoinCell(ctx context.Context, dir, local *Store, cfg CellConfig) (*Cell, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("postgres: cell endpoint must be an HTTP(S) service URL without credentials, query or fragment")
	}
	if dir == nil || local == nil || cfg.Domain == "" || cfg.StreamType == "" || cfg.Name == "" {
		return nil, errors.New("postgres: directory, local database, domain, stream type and cell name required")
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	source, err := partitionSource(ctx, local)
	if err != nil {
		return nil, err
	}
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	directory, err := partitionSource(probe, dir)
	if err != nil && dir.pool.Ping(probe) == nil {
		cancel()
		return nil, err
	}
	cancel()
	if err != nil {
		return resumeCell(ctx, dir, local, cfg, source, err)
	}
	if directory == source {
		return nil, errors.New("postgres: directory and cell need distinct databases")
	}
	p := &Partitions{dir: dir, domain: cfg.Domain, typ: cfg.StreamType, cells: map[string]*Store{cfg.Name: local}}
	if _, err := p.register(ctx, []string{cfg.Name}, map[string]string{cfg.Name: source}, true); err != nil {
		return nil, err
	}
	if err := p.enroll(ctx, cfg.Name, directory); err != nil {
		return nil, err
	}
	tag, err := dir.pool.Exec(ctx, `UPDATE urdr_cells SET endpoint=$3,address_version=address_version+1,live_until=now()+interval '10 seconds' WHERE domain=$1 AND cell=$2 AND (endpoint<>$3 OR live_until IS NULL)
 RETURNING pg_notify('urdr_cell_changes','')`, cfg.Domain, cfg.Name, cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	if _, err := local.pool.Exec(ctx, `INSERT INTO urdr_meta(key,value) VALUES('partition_endpoint',$1)
 ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value WHERE urdr_meta.value<>EXCLUDED.value`, cfg.Endpoint); err != nil {
		return nil, err
	}
	c, worker := newCell(ctx, dir, local, cfg, source)
	for {
		more, err := c.syncRoutes(ctx)
		if err != nil {
			c.cancel()
			return nil, err
		}
		if !more {
			break
		}
	}
	go c.run(worker)
	if tag.RowsAffected() > 0 {
		key := ""
		if err := c.waitPublished(ctx, &key); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

func newCell(ctx context.Context, dir, local *Store, cfg CellConfig, source string) (*Cell, context.Context) {
	local.cellReads.Store(true)
	worker, cancel := context.WithCancel(ctx)
	c := &Cell{cfg: cfg, dir: dir, local: local, source: source, cancel: cancel, stopped: make(chan struct{}), grantWake: make(chan struct{}, 1), moveWake: make(chan struct{}, 1), replicaWake: make(chan struct{}, 1)}
	return c, worker
}

// Close stops local work. The durable owner and service address survive a
// process restart. It closes pools created by OpenCell. For JoinCell the
// caller closes both pools after Close returns.
func (c *Cell) Close() {
	c.cancel()
	<-c.stopped
	if c.ownsPools {
		c.local.Close()
		c.dir.Close()
	}
}

// WaitRebalanced waits for this cell's inbound redistribution to finish.
func (c *Cell) WaitRebalanced(ctx context.Context) error {
	if c.offline.Load() {
		return ErrDirectoryUnavailable
	}
	for {
		var pending bool
		if err := c.dir.pool.QueryRow(ctx, `SELECT rebalance FROM urdr_cells WHERE domain=$1 AND cell=$2`, c.cfg.Domain, c.cfg.Name).Scan(&pending); err != nil {
			return err
		}
		if !pending {
			return c.waitPublished(ctx, nil)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stopped:
			return context.Canceled
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// ResolveEndpoint uses the local fence to recognize keys this cell owns.
// Replicated remote routes need no directory access. Only misses use the directory.
func (c *Cell) ResolveEndpoint(ctx context.Context, key string) (string, string, error) {
	if key == "" {
		return "", "", errors.New("postgres: empty partition key")
	}
	// A move retires the old guard before enabling the new one. A missed
	// notification cannot make a former owner appear active.
	var owner, endpoint string
	err := c.local.pool.QueryRow(ctx, `SELECT $3::text,value FROM urdr_meta WHERE key='partition_endpoint'
 AND EXISTS(SELECT FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2 AND state='active')
 UNION ALL
 SELECT r.owner,p.endpoint FROM urdr_route_replica r JOIN urdr_peer_replica p ON p.cell=r.owner
 WHERE r.partition_key=$2 AND r.owner<>$3
 AND NOT EXISTS(SELECT FROM urdr_partitions WHERE stream_type=$1 AND stream_id=$2 AND state='active')
 LIMIT 1`, c.cfg.StreamType, key, c.cfg.Name).Scan(&owner, &endpoint)
	if err == nil {
		return owner, endpoint, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", "", err
	}
	if c.offline.Load() {
		return "", "", ErrDirectoryUnavailable
	}
	var deadline time.Time
	for {
		var name, address, phase string
		err := c.dir.pool.QueryRow(ctx, `SELECT r.cell,c.endpoint,r.phase FROM urdr_routes r
 JOIN urdr_cells c USING(domain,cell) WHERE r.domain=$1 AND partition_key=$2`, c.cfg.Domain, key).Scan(&name, &address, &phase)
		if errors.Is(err, pgx.ErrNoRows) && deadline.IsZero() {
			_, err = c.dir.pool.Exec(ctx, `INSERT INTO urdr_routes(domain,partition_key,cell,phase)
 SELECT domain,$2,cell,'grant' FROM urdr_cells WHERE domain=$1 AND endpoint<>'' AND live_until>now()
 ORDER BY hashtextextended(cell,hashtextextended($2,0)) DESC,cell LIMIT 1
 ON CONFLICT DO NOTHING RETURNING pg_notify('urdr_grants_'||md5(cell),'')`, c.cfg.Domain, key)
			if err != nil {
				return "", "", err
			}
			deadline = time.Now().Add(2 * time.Second)
			continue
		}
		if err != nil {
			return "", "", err
		}
		if address == "" {
			return "", "", fmt.Errorf("postgres: cell %q has no endpoint", name)
		}
		switch phase {
		case "", "export":
			if !deadline.IsZero() {
				if err := c.waitPublished(ctx, &key); err != nil {
					return "", "", err
				}
			}
			return name, address, nil
		case "grant":
			if deadline.IsZero() {
				deadline = time.Now().Add(2 * time.Second)
			}
			if time.Now().After(deadline) {
				return "", "", ErrMoving
			}
			if name == c.cfg.Name {
				if err := c.grant(ctx, []string{key}); err != nil {
					return "", "", err
				}
			} else if !sleepJitter(ctx, 5*time.Millisecond) {
				return "", "", ctx.Err()
			}
		default:
			return "", "", ErrMoving
		}
	}
}

// A delayed grant cannot overwrite a retired fence. The directory enters
// normal service only after the local transaction has committed.
func (c *Cell) grant(ctx context.Context, keys []string) error {
	if _, err := c.local.pool.Exec(ctx, `INSERT INTO urdr_partitions(stream_type,stream_id,state)
 SELECT $1,id,'active' FROM unnest($2::text[]) id ORDER BY id ON CONFLICT DO NOTHING`, c.cfg.StreamType, keys); err != nil {
		return err
	}
	_, err := c.dir.pool.Exec(ctx, `UPDATE urdr_routes SET phase='' WHERE domain=$1 AND cell=$2 AND partition_key=ANY($3) AND phase='grant'`, c.cfg.Domain, c.cfg.Name, keys)
	return err
}
