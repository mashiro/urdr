//go:build fdb

package fdbcell

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

func (g *gateway) uniqueKey(namespace, value string) fdb.Key {
	j := g.shard(store.StreamRef{Type: namespace, ID: value})
	return g.key(j, "unique", namespace, value)
}

func (g *gateway) ownerKey(ref store.StreamRef, k cellatomic.Key) fdb.Key {
	return g.streamKey("owner", ref, k.Namespace, k.Value)
}

func decodePair(raw []byte) (string, string, error) {
	pair, err := tuple.Unpack(raw)
	if err != nil || len(pair) != 2 {
		return "", "", gap()
	}
	a, okA := pair[0].(string)
	b, okB := pair[1].(string)
	if !okA || !okB || a == "" || b == "" {
		return "", "", gap()
	}
	return a, b, nil
}

func (g *gateway) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	if err := cellatomic.CheckLookup(r); err != nil {
		return nil, err
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupUniqueResponse, error) {
		raw := tx.Get(g.uniqueKey(r.GetNamespace(), r.GetValue())).MustGet()
		if raw == nil {
			return &v.LookupUniqueResponse{}, nil
		}
		typ, id, err := decodePair(raw)
		if err != nil {
			return nil, err
		}
		return v.LookupUniqueResponse_builder{StreamType: typ, StreamId: id}.Build(), nil
	})
}

// ownedClaims reads the bounded reverse index of one stream. Reading
// this range also conflicts with concurrent changes to ownership.
func (g *gateway) ownedClaims(tx fdb.ReadTransaction, ref store.StreamRef, owners map[cellatomic.Key]store.StreamRef) error {
	prefix := g.streamKey("owner", ref)
	rng, err := fdb.PrefixRange(prefix)
	if err != nil {
		return err
	}
	rows := tx.GetRange(rng, fdb.RangeOptions{Limit: cellatomic.MaxClaims + 1}).GetSliceOrPanic()
	if len(rows) > cellatomic.MaxClaims {
		return gap()
	}
	for _, row := range rows {
		ns, value, err := decodePair(row.Key[len(prefix):])
		if err != nil {
			return err
		}
		k := cellatomic.Key{Namespace: ns, Value: value}
		if cur, ok := owners[k]; ok && cur != ref {
			return gap()
		}
		owners[k] = ref
	}
	return nil
}

func (g *gateway) stageClaims(tx fdb.Transaction, r *v.CommitAtomicRequest) error {
	reads := map[cellatomic.Key]fdb.FutureByteSlice{}
	for _, u := range r.GetUniques() {
		for _, values := range [][]string{u.GetClaim(), u.GetRelease()} {
			for _, value := range values {
				k := cellatomic.Key{Namespace: u.GetNamespace(), Value: value}
				if _, ok := reads[k]; !ok {
					reads[k] = tx.Get(g.uniqueKey(k.Namespace, k.Value))
				}
			}
		}
	}
	current := map[cellatomic.Key]store.StreamRef{}
	for _, d := range r.GetDecisions() {
		// A claim is created only by an event, so a new stream owns none.
		if d.GetExpectedVersion() != 0 {
			if err := g.ownedClaims(tx, streamRef(d), current); err != nil {
				return err
			}
		}
	}
	for k, read := range reads {
		raw := read.MustGet()
		if raw == nil {
			if _, ok := current[k]; ok {
				return gap()
			}
			continue
		}
		typ, id, err := decodePair(raw)
		if err != nil {
			return err
		}
		ref := store.StreamRef{Type: typ, ID: id}
		if owner, ok := current[k]; ok && owner != ref {
			return gap()
		}
		current[k] = ref
	}
	next, err := cellatomic.Changes(current, r)
	if err != nil {
		return err
	}
	for k, owner := range current {
		if next[k] == owner {
			continue
		}
		tx.Clear(g.ownerKey(owner, k))
		if _, ok := next[k]; !ok {
			tx.Clear(g.uniqueKey(k.Namespace, k.Value))
		}
	}
	for k, owner := range next {
		if current[k] == owner {
			continue
		}
		tx.Set(g.uniqueKey(k.Namespace, k.Value), tuple.Tuple{owner.Type, owner.ID}.Pack())
		tx.Set(g.ownerKey(owner, k), []byte{1})
	}
	return nil
}
