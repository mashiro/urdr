package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/mashiro/urdr/store"
)

// ClusterConfig fixes the layout of a dedicated storage domain.
// Buckets defaults to 1024 and cannot change after enrollment.
type ClusterConfig struct {
	Domain, StreamType string
	Buckets            int
}

type assignment struct {
	owner string
	hops  int
}

// Cluster manages bucket transfers and a process-local routing table.
// The directory and event database pools belong to the caller.
type Cluster struct {
	ctx    context.Context
	cancel context.CancelFunc
	dir    *Store
	cfg    ClusterConfig
	add    sync.Mutex
	wg     sync.WaitGroup

	mu       sync.RWMutex
	members  map[string]*Cell
	watchers map[string]context.CancelFunc
	changed  chan struct{}
	routes   []assignment
}

var _ store.Cluster = (*Cluster)(nil)

// OpenCluster migrates and joins named event databases in name order.
// Use a service lifetime context. Only the first database may hold data.
// An enrolled cluster can reopen while the directory is offline.
func OpenCluster(ctx context.Context, dir *Store, cfg ClusterConfig, databases map[string]*Store) (*Cluster, error) {
	if dir == nil || len(databases) == 0 || cfg.Domain == "" || cfg.StreamType == "" || cfg.Buckets < 0 || cfg.Buckets > 65536 {
		return nil, errors.New("postgres: cluster needs a directory, domain, stream type, databases and a valid bucket count")
	}
	if cfg.Buckets == 0 {
		cfg.Buckets = 1024
	}
	probe, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if err := dir.Migrate(probe, nil); err != nil && (ctx.Err() != nil || dir.pool.Ping(probe) == nil) {
		return nil, err
	}
	life, cancel := context.WithCancel(ctx)
	c := &Cluster{ctx: life, cancel: cancel, dir: dir, cfg: cfg, members: map[string]*Cell{}, watchers: map[string]context.CancelFunc{}, changed: make(chan struct{}), routes: make([]assignment, cfg.Buckets)}
	for _, name := range slices.Sorted(maps.Keys(databases)) {
		if err := c.Add(ctx, name, databases[name]); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}

// Add attaches a database and starts automatic redistribution. Call Add
// on each process with the same name and database. The operation can be
// retried after a failure, including a failure after enrollment.
func (c *Cluster) Add(ctx context.Context, name string, db *Store) error {
	c.add.Lock()
	defer c.add.Unlock()
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if name == "" || db == nil {
		return errors.New("postgres: named event database required")
	}
	if existing := c.members[name]; existing != nil {
		if existing.local == db {
			return nil
		}
		return fmt.Errorf("postgres: database %q already attached", name)
	}
	if err := db.Migrate(ctx, nil); err != nil {
		return err
	}
	cell, err := joinCell(ctx, c.ctx, c.dir, db, CellConfig{Domain: c.cfg.Domain, StreamType: c.cfg.StreamType, Name: name, Buckets: c.cfg.Buckets})
	if err != nil {
		return fmt.Errorf("postgres: joining %q: %w", name, err)
	}
	// Even during a directory outage, never combine replicas enrolled
	// against different directories or reuse a cloned source identity.
	for _, m := range c.members {
		if m.directory != cell.directory || m.source == cell.source || m.local.shards != db.shards {
			cell.Close()
			return errors.New("postgres: inconsistent cluster membership")
		}
	}
	refresh := c.routeReader(cell)
	if _, err := refresh(ctx); err != nil {
		cell.Close()
		return err
	}
	c.mu.Lock()
	c.members[name] = cell
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
	watch, stop := context.WithCancel(c.ctx)
	c.watchers[name] = stop
	c.wg.Go(func() { cell.loop(watch, nil, refresh) })
	return nil
}

// routeReader watches a durable replica. Only a change requires reading
// the full map. Different members can lag independently, so merge by hop.
func (c *Cluster) routeReader(cell *Cell) func(context.Context) (bool, error) {
	var last string
	return func(ctx context.Context) (bool, error) {
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var revision string
		if err := cell.local.pool.QueryRow(probe, `SELECT value FROM urdr_meta WHERE key='route_revision'`).Scan(&revision); err != nil {
			cell.reachable.Store(false)
			return false, err
		}
		cell.reachable.Store(true)
		if revision == last {
			return false, nil
		}
		if err := c.refresh(ctx, cell); err != nil {
			return false, err
		}
		last = revision
		return false, nil
	}
}

func (c *Cluster) refresh(ctx context.Context, cell *Cell) error {
	rows, err := cell.local.pool.Query(ctx, `SELECT partition_key::int,owner,hops FROM urdr_route_replica`)
	if err != nil {
		return err
	}
	type update struct {
		bucket int
		assignment
	}
	updates, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (update, error) {
		var u update
		err := row.Scan(&u.bucket, &u.owner, &u.hops)
		return u, err
	})
	if err != nil {
		return err
	}
	if len(updates) != len(c.routes) {
		return errors.New("postgres: incomplete bucket replica")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, u := range updates {
		if u.bucket < 0 || u.bucket >= len(c.routes) {
			return errors.New("postgres: invalid bucket")
		}
		if old := c.routes[u.bucket]; old.owner == "" || old.hops < u.hops {
			c.routes[u.bucket] = u.assignment
		}
	}
	return nil
}

// Ready reports whether the most recent background checks saw a live database.
func (c *Cluster) Ready() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, m := range c.members {
		if m.reachable.Load() {
			return c.ctx.Err() == nil
		}
	}
	return false
}

// StreamType returns the domain's only movable stream type.
func (c *Cluster) StreamType() string { return c.cfg.StreamType }

// Owner hashes the stream ID exactly as urdr_partition_id does. Neither
// this hint nor membership grants authority. The database checks the guard.
func (c *Cluster) Owner(ref store.StreamRef) (string, store.Store, error) {
	if ref.Type != c.cfg.StreamType || ref.ID == "" {
		return "", nil, errors.New("postgres: invalid cluster stream")
	}
	digest := sha256.Sum256([]byte(ref.ID))
	bucket := int(binary.BigEndian.Uint16(digest[:2])) % len(c.routes)
	c.mu.RLock()
	defer c.mu.RUnlock()
	m := c.members[c.routes[bucket].owner]
	if m == nil || c.ctx.Err() != nil {
		return "", nil, errors.New("postgres: cluster owner unavailable")
	}
	return m.source, m.local, nil
}

// Sources returns the attached logs and a notification of the next addition.
func (c *Cluster) Sources() (map[string]store.Store, <-chan struct{}) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sources := make(map[string]store.Store, len(c.members))
	for _, m := range c.members {
		sources[m.source] = m.local
	}
	return sources, c.changed
}

// WaitRebalanced waits for attached members and refreshes local routing.
func (c *Cluster) WaitRebalanced(ctx context.Context) error {
	c.mu.RLock()
	members := slices.Collect(maps.Values(c.members))
	c.mu.RUnlock()
	for _, m := range members {
		if err := m.WaitRebalanced(ctx); err != nil {
			return err
		}
	}
	for _, m := range members {
		if err := c.refresh(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

// Close stops placement work. It does not close the caller's pools.
func (c *Cluster) Close() {
	c.cancel()
	c.add.Lock()
	defer c.add.Unlock()
	for _, m := range c.members {
		m.Close()
	}
	c.wg.Wait()
}

// Detach stops local workers after the registry publishes a sealed archive.
// It never changes ownership or removes data. The caller closes the pool.
func (c *Cluster) Detach(name string) {
	c.add.Lock()
	defer c.add.Unlock()
	c.mu.Lock()
	m := c.members[name]
	if m != nil {
		delete(c.members, name)
		close(c.changed)
		c.changed = make(chan struct{})
	}
	c.mu.Unlock()
	if m != nil {
		c.watchers[name]()
		delete(c.watchers, name)
		m.Close()
	}
}
