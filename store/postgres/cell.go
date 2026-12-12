package postgres

import (
	"context"
	"errors"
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
	// Buckets sets the immutable partition count. Zero selects 1024.
	Buckets int
}

// Cell discovers service addresses through a shared directory. Only the local
// store and directory are accessible to its background workers.
type Cell struct {
	renewed               time.Time
	offline               atomic.Bool
	reachable             atomic.Bool
	cfg                   CellConfig
	dir, local            *Store
	source, directory     string
	cancel                context.CancelFunc
	stopped               chan struct{}
	ownsPools             bool
	moveWake, replicaWake chan struct{}
}

// JoinCell enrolls a local database and advertises its endpoint after enrollment.
// Use a service lifetime context. All replicas must advertise the same endpoint.
func JoinCell(ctx context.Context, dir, local *Store, cfg CellConfig) (*Cell, error) {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("postgres: cell endpoint must be an HTTP(S) service URL without credentials, query or fragment")
	}
	return joinCell(ctx, ctx, dir, local, cfg)
}

// A storage member has no service endpoint. Only JoinCell accepts a URL.
func joinCell(ctx, lifetime context.Context, dir, local *Store, cfg CellConfig) (*Cell, error) {
	if dir == nil || local == nil || cfg.Domain == "" || cfg.StreamType == "" || cfg.Name == "" {
		return nil, errors.New("postgres: directory, local database, domain, stream type and cell name required")
	}
	if cfg.Buckets == 0 {
		cfg.Buckets = 1024
	}
	if cfg.Buckets < 1 || cfg.Buckets > 65536 {
		return nil, errors.New("postgres: bucket count must be between 1 and 65536")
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
		return resumeCell(ctx, lifetime, dir, local, cfg, source, err)
	}
	if directory == source {
		return nil, errors.New("postgres: directory and cell need distinct databases")
	}
	p := partitionDomain{storage: cfg.Endpoint == "", buckets: cfg.Buckets, dir: dir, domain: cfg.Domain, typ: cfg.StreamType, shards: local.shards}
	if err := p.enroll(ctx, local, cfg.Name, directory, source); err != nil {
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
	c, worker := newCell(lifetime, dir, local, cfg, source, directory)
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

func newCell(ctx context.Context, dir, local *Store, cfg CellConfig, source, directory string) (*Cell, context.Context) {
	local.cellReads.Store(true)
	worker, cancel := context.WithCancel(ctx)
	c := &Cell{cfg: cfg, dir: dir, local: local, source: source, directory: directory, cancel: cancel, stopped: make(chan struct{}), moveWake: make(chan struct{}, 1), replicaWake: make(chan struct{}, 1)}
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

// ResolveEndpoint resolves even unseen IDs from the local bucket map.
// A retired or staged local owner must never serve a stale assignment.
func (c *Cell) ResolveEndpoint(ctx context.Context, key string) (string, string, error) {
	if key == "" {
		return "", "", errors.New("postgres: empty partition key")
	}
	var owner, endpoint string
	err := c.local.pool.QueryRow(ctx, `SELECT r.owner,p.endpoint FROM urdr_route_replica r
 JOIN urdr_peer_replica p ON p.cell=r.owner WHERE r.partition_key=urdr_partition_id($1)
 AND (r.owner<>$2 OR EXISTS(SELECT FROM urdr_partitions WHERE stream_type=$3 AND stream_id=r.partition_key AND state='active'))`, key, c.cfg.Name, c.cfg.StreamType).Scan(&owner, &endpoint)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", ErrMoving
	}
	return owner, endpoint, err
}
