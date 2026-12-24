package urdrtest

import (
	"bytes"
	"context"
	"fmt"
	"maps"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

type emissionService = emission.Service

// emissions holds what the shards of a database keep. The lock of the Cluster
// makes one version of all of them.
type emissions struct {
	c       *Cluster
	version uint64
	records map[string][]byte
	known   emission.Definitions
}

// emission returns the active definition. The caller holds the lock.
func (c *Cluster) emission() (*emission.Definition, error) {
	e := c.emissions
	return e.known.Version(e.version, func(key string) ([]byte, error) { return e.records[key], nil })
}

func (e *emissions) Identity() (source, epoch string) { return e.c.source, e.c.tokens.Epoch() }

func (e *emissions) Read(ctx context.Context, fn func(emission.Get) error) error {
	return e.Update(ctx, func(tx emission.Tx) error { return fn(tx.Get) })
}

func (e *emissions) Update(ctx context.Context, fn func(emission.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.c.mu.Lock()
	defer e.c.mu.Unlock()
	tx := &emissionTx{e, e.version, map[string][]byte{}}
	if err := fn(tx); err != nil {
		return err
	}
	e.version = tx.version
	maps.Copy(e.records, tx.records)
	return nil
}

func (e *emissions) DropClaims(ctx context.Context, namespace string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	e.c.mu.Lock()
	defer e.c.mu.Unlock()
	maps.DeleteFunc(e.c.claims, func(k cellatomic.Key, _ *claimGroup) bool { return k.Namespace == namespace })
	for _, groups := range e.c.groups {
		delete(groups, namespace)
	}
	return false, nil
}

// emissionTx holds the records back until the transaction succeeds.
type emissionTx struct {
	*emissions
	version uint64
	records map[string][]byte
}

func (tx *emissionTx) Get(key string) ([]byte, error) {
	if value, ok := tx.records[key]; ok {
		return value, nil
	}
	return tx.emissions.records[key], nil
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
			ends[j] = store.ScopePosition(tx.c.source, fmt.Sprintf("%d:%d", j, len(log)))
		}
	}
	return ends, nil
}

func (tx *emissionTx) Group(name string) (*v.GroupContract, error) {
	entry := tx.c.state[0][cellstate.ContractKey(name)]
	for j := range tx.c.shards {
		if l := tx.c.lanes[laneKey{name, j}]; l == nil || l.unstarted {
			return nil, nil
		}
	}
	if entry == nil {
		return nil, nil
	}
	g := new(v.GroupContract)
	return g, proto.Unmarshal(entry.GetValue(), g)
}

func (tx *emissionTx) Handled(name string, ends []string) (bool, error) {
	for j, end := range ends {
		if end == "" {
			continue
		}
		last, err := store.ParseEventKey(end)
		if err != nil {
			return false, err
		}
		if l := tx.c.lanes[laneKey{name, j}]; l == nil || l.unstarted || l.ack < last.Seq || l.Parked > 0 {
			return false, nil
		}
	}
	return true, nil
}

func (tx *emissionTx) Claim(r *v.CommitAtomicRequest) error {
	if tx.c.deleted[cellatomic.Ref(r.GetDecisions()[0])] {
		return nil
	}
	return tx.c.applyClaims(r)
}
