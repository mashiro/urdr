package urdrtest

import (
	"bytes"
	"context"
	"maps"
	"time"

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
	tx := &emissionTx{c: c, version: c.emission, records: map[string][]byte{}, marks: map[store.StreamRef]emission.Mark{}}
	if err := fn(tx); err != nil {
		if tx.before != nil {
			c.deliveries = *tx.before
		}
		return err
	}
	for ref, m := range tx.marks {
		delete(c.closed, ref)
		switch m {
		case emission.Closed:
			c.closed[ref] = true
		case emission.Erased:
			c.deleted[ref] = true
			maps.DeleteFunc(c.rows, func(k rowKey, _ madeRow) bool { return k.ref == ref })
		case emission.Open:
		}
	}
	for _, change := range tx.rows {
		change()
	}
	c.emission = tx.version
	maps.Copy(c.emissionRecords, tx.records)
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
	marks   map[store.StreamRef]emission.Mark
	// rows changes lists.
	rows []func()
	// before is what the subscribers had, if the transaction changed any.
	before *deliveries
}

// change keeps what an error has to bring back.
func (tx *emissionTx) change() {
	if tx.before == nil {
		before := tx.c.deliveries.copy()
		tx.before = &before
	}
}

func (tx *emissionTx) Mark(ref store.StreamRef) (emission.Mark, error) {
	if m, ok := tx.marks[ref]; ok {
		return m, nil
	}
	return tx.c.mark(ref)
}

func (c *Cluster) mark(ref store.StreamRef) (emission.Mark, error) {
	switch {
	case c.deleted[ref]:
		return emission.Erased, nil
	case c.closed[ref]:
		return emission.Closed, nil
	}
	return emission.Open, nil
}

func (tx *emissionTx) ForgetSends(ref store.StreamRef) (positions []string, err error) {
	tx.change()
	for k, l := range tx.c.lanes {
		if k.shard == store.Shard(ref, tx.c.shards) {
			var gone []string
			l.Effects, gone = l.Effects.Forget(ref)
			positions = append(positions, gone...)
		}
	}
	return positions, nil
}

func (tx *emissionTx) Shards() int { return tx.c.shards }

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
	return tx.Change(store.Shard(cellatomic.Ref(r), tx.c.shards), changes...)
}

func (tx *emissionTx) Unpark(ref store.StreamRef) error {
	return tx.Change(store.Shard(ref, tx.c.shards), tx.c.unpark(ref)...)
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
	tx.change()
	for _, name := range names {
		for j := range tx.c.shards {
			if l := tx.c.lanes[laneKey{name, j}]; l != nil {
				l.limit = at(j)
			}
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

func (tx *emissionTx) State(shard int, prefix, after string, limit int) ([]*v.StateEntry, error) {
	return tx.c.scanState(int32(shard), prefix, after, limit), nil
}

func (tx *emissionTx) Change(shard int, changes ...*v.StateChange) error {
	tx.change()
	_, err := tx.c.applyState(v.ApplyStateRequest_builder{Shard: int32(shard), Changes: changes}.Build())
	return err
}

func (tx *emissionTx) Forget(shard int, e *v.StateEntry) error {
	if now := tx.c.state[int32(shard)][e.GetKey()]; now == nil || now.GetVersion() != e.GetVersion() || !bytes.Equal(now.GetValue(), e.GetValue()) {
		return nil
	}
	return tx.Change(shard, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
}

func (tx *emissionTx) Now() (time.Time, error) { return tx.c.now(), nil }

func (tx *emissionTx) Known(name string) (bool, error) {
	for _, key := range cellstate.SubscriberKeys(name) {
		if tx.c.state[0][key] != nil {
			return true, nil
		}
	}
	return len(tx.c.owners(name)) > 0, nil
}

func (tx *emissionTx) SetLanes(name, contractID string, frozen bool) error {
	tx.change()
	marker := cellstate.Marker{Paused: tx.c.paused(name), HandlerVersion: tx.c.handlerVersion(name)}
	if _, err := tx.c.applyState(cellstate.Mark(name, marker)); err != nil {
		return err
	}
	for j := range tx.c.shards {
		l := tx.c.lanes[laneKey{name, j}]
		l.contract, l.frozen = contractID, frozen
		l.Lane = l.Restart(time.Now())
	}
	return nil
}

func (tx *emissionTx) Fence(name string) (bool, error) {
	for j := range tx.c.shards {
		if a := tx.c.lanes[laneKey{name, j}].active; a != nil && time.Now().Before(a.expires) {
			return false, nil
		}
	}
	tx.change()
	for j := range tx.c.shards {
		if l := tx.c.lanes[laneKey{name, j}]; l.active != nil {
			delete(tx.c.grants, l.active.id)
			l.active = nil
		}
	}
	return true, nil
}

func (tx *emissionTx) Unresolved(name string) (bool, error) {
	for j := range tx.c.shards {
		if len(tx.c.lanes[laneKey{name, j}].Effects) > 0 {
			return true, nil
		}
	}
	return false, nil
}

func (tx *emissionTx) Fork(from, to, contractID string) error {
	tx.change()
	marker := cellstate.Marker{Paused: tx.c.paused(from)}
	for j := range tx.c.shards {
		source := tx.c.lanes[laneKey{from, j}]
		tx.c.lanes[laneKey{to, j}] = &testLane{contract: contractID, paused: marker.Paused, frozen: true, start: source.start, ack: source.ack}
	}
	_, err := tx.c.applyState(cellstate.Mark(to, marker))
	return err
}

func (tx *emissionTx) Drop(name string) error {
	tx.change()
	for _, entries := range tx.c.state {
		maps.DeleteFunc(entries, func(key string, _ *v.StateEntry) bool { return cellstate.GroupKey(key, name, name) != "" })
	}
	for _, key := range cellstate.SubscriberKeys(name) {
		delete(tx.c.state[0], key)
	}
	for j := range tx.c.shards {
		delete(tx.c.lanes, laneKey{name, j})
	}
	return nil
}

func (tx *emissionTx) Owner(id string) (string, error) { return tx.c.processors[id], nil }

func (tx *emissionTx) SetOwner(id, name string) error {
	tx.change()
	if tx.c.processors[id] = name; name == "" {
		delete(tx.c.processors, id)
	}
	return nil
}
