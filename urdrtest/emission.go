package urdrtest

import (
	"bytes"
	"context"
	"maps"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

type emissionService = emission.Service

// emissions is the contract of a database as one Cluster reaches it.
type emissions struct{ c *Cluster }

func (d *database) emissionRecord(key string) ([]byte, error) { return d.emissionRecords[key], nil }

// contract returns the active definition. The caller holds the lock.
func (c *Cluster) contract() (*emission.Definition, error) {
	return c.known.Version(c.emission, c.emissionRecord)
}

func (e emissions) Identity() (source, epoch string) { return e.c.source, e.c.Epoch() }

func (e emissions) Read(ctx context.Context, fn func(emission.Get) error) error {
	return e.Update(ctx, func(tx emission.Tx) error { return fn(tx.Get) })
}

func (e emissions) Update(ctx context.Context, fn func(emission.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.c.lock(); err != nil {
		return err
	}
	defer e.c.mu.Unlock()
	return e.c.updateEmission(fn)
}

// updateEmission is one transaction. The caller holds the lock.
func (c *Cluster) updateEmission(fn func(emission.Tx) error) error {
	tx := &emissionTx{c: c, version: c.emission, records: map[string][]byte{}, limits: map[laneKey]*uint64{}, marks: map[store.StreamRef]emission.Mark{}}
	if err := fn(tx); err != nil {
		return err
	}
	for shard, changes := range tx.changes {
		if _, err := c.applyState(v.ApplyStateRequest_builder{Shard: int32(shard), Changes: changes}.Build()); err != nil {
			return err
		}
	}
	for ref, m := range tx.marks {
		delete(c.closed, ref)
		switch m {
		case emission.Closed:
			c.closed[ref] = true
		case emission.Erased:
			c.deleted[ref] = true
		case emission.Open:
		}
	}
	c.emission = tx.version
	maps.Copy(c.emissionRecords, tx.records)
	for k, limit := range tx.limits {
		if l := c.lanes[k]; l != nil {
			l.limit = limit
		}
	}
	return nil
}

func (e emissions) Exclude(ctx context.Context, fn func(emission.Tx) error) error {
	return e.Update(ctx, fn)
}

func (e emissions) Sweep(ctx context.Context, ref store.StreamRef) error {
	return e.Update(ctx, func(emission.Tx) error {
		e.c.sweep(ref)
		return nil
	})
}

func (e emissions) DropClaims(ctx context.Context, namespace string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := e.c.lock(); err != nil {
		return false, err
	}
	defer e.c.mu.Unlock()
	maps.DeleteFunc(e.c.claims, func(k cellatomic.Key, _ *claimGroup) bool { return k.Namespace == namespace })
	for _, groups := range e.c.groups {
		delete(groups, namespace)
	}
	return false, nil
}

// emissionTx holds the records back until the transaction succeeds.
type emissionTx struct {
	c       *Cluster
	version uint64
	records map[string][]byte
	limits  map[laneKey]*uint64
	marks   map[store.StreamRef]emission.Mark
	changes map[int][]*v.StateChange
}

func (tx *emissionTx) Mark(ref store.StreamRef) (emission.Mark, error) {
	if m, ok := tx.marks[ref]; ok {
		return m, nil
	}
	switch {
	case tx.c.deleted[ref]:
		return emission.Erased, nil
	case tx.c.closed[ref]:
		return emission.Closed, nil
	}
	return emission.Open, nil
}

func (tx *emissionTx) SetMark(ref store.StreamRef, m emission.Mark) error {
	tx.marks[ref] = m
	return nil
}

func (tx *emissionTx) Followers(ref store.StreamRef) (names []string, err error) {
	j := store.Shard(ref, tx.c.shards)
	for k, l := range tx.c.lanes {
		if k.shard == j && !l.unstarted {
			names = append(names, k.subscriber)
		}
	}
	return names, nil
}

func (tx *emissionTx) Drained(r *v.DeleteStreamRequest) error {
	changes, err := tx.c.drained(r)
	if err != nil {
		return err
	}
	tx.changes = map[int][]*v.StateChange{store.Shard(cellatomic.Ref(r), tx.c.shards): changes}
	return nil
}

func (tx *emissionTx) Get(key string) ([]byte, error) {
	if value, ok := tx.records[key]; ok {
		return value, nil
	}
	return tx.c.emissionRecord(key)
}

func (tx *emissionTx) Put(key string, value []byte) error {
	tx.records[key] = bytes.Clone(value)
	return nil
}

func (*emissionTx) Stop() error { return nil }

func (tx *emissionTx) SetVersion(version uint64) error {
	tx.version = version
	return nil
}

func (tx *emissionTx) Written(typ string) (bool, error) {
	for ref := range tx.c.streams {
		if ref.Type == typ {
			return true, nil
		}
	}
	return false, nil
}

func (tx *emissionTx) Ends() ([]string, error) {
	ends := make([]string, tx.c.shards)
	for j, log := range tx.c.logs {
		if len(log) > 0 {
			ends[j] = log[len(log)-1].GetPosition()
		}
	}
	return ends, nil
}

func (tx *emissionTx) Group(name string) (*v.GroupContract, error) {
	placed := true
	for j := range tx.c.shards {
		l := tx.c.lanes[laneKey{name, j}]
		placed = placed && l != nil && !l.unstarted
	}
	return cellstate.Group(name, tx.c.state[0][cellstate.ContractKey(name)], tx.c.owners(name), placed)
}

func (tx *emissionTx) Handled(name string, ends []string) (bool, error) {
	for j, end := range ends {
		if end == "" {
			continue
		}
		_, last, err := tx.c.place(end)
		if err != nil {
			return false, err
		}
		if l := tx.c.lanes[laneKey{name, j}]; l == nil || l.unstarted || l.ack < last || l.Parked > 0 {
			return false, nil
		}
	}
	return true, nil
}

func (tx *emissionTx) Hold(names []string) error {
	tx.limit(names, func(int) *uint64 { return new(uint64(0)) })
	return nil
}

func (tx *emissionTx) Cut(names []string) ([]string, error) {
	tx.limit(names, func(j int) *uint64 { return new(uint64(len(tx.c.logs[j]))) })
	return tx.Ends()
}

func (tx *emissionTx) Open(names []string) error {
	tx.limit(names, func(int) *uint64 { return nil })
	return nil
}

func (tx *emissionTx) limit(names []string, at func(shard int) *uint64) {
	for _, name := range names {
		for j := range tx.c.shards {
			tx.limits[laneKey{name, j}] = at(j)
		}
	}
}

func (tx *emissionTx) Starts(name string) ([]string, error) {
	starts := make([]string, tx.c.shards)
	for j := range starts {
		if l := tx.c.lanes[laneKey{name, j}]; l != nil && l.start > 0 {
			starts[j] = tx.c.position(j, l.start)
		}
	}
	return starts, nil
}

func (tx *emissionTx) ShardOf(position string) (int, error) {
	j, _, err := tx.c.place(position)
	return j, err
}

func (tx *emissionTx) ComparePositions(a, b string) (int, bool) { return tx.c.ComparePositions(a, b) }

func (tx *emissionTx) Claim(r *v.CommitAtomicRequest) error {
	if tx.c.deleted[cellatomic.Ref(r.GetDecisions()[0])] {
		return nil
	}
	return tx.c.applyClaims(r)
}
