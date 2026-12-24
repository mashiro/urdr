package foundationdb

import (
	"context"
	"encoding/binary"
	"math"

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

// A generation of zero uses the original pair and reverse index. Nonzero
// generations start with an integer in the reverse index, so no generation's
// prefix can include another's. An empty namespace covers a deleted stream.
type claimOwner struct {
	ref        store.StreamRef
	generation int64
}

func (o claimOwner) pack() []byte {
	fields := tuple.Tuple{o.ref.Type, o.ref.ID}
	if o.generation != 0 {
		fields = append(fields, o.generation)
	}
	return fields.Pack()
}

func unpackOwner(raw []byte) (claimOwner, error) {
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) < 2 || len(fields) > 3 {
		return claimOwner{}, gap()
	}
	typ, _ := fields[0].(string)
	id, _ := fields[1].(string)
	var generation int64
	if len(fields) == 3 {
		generation, _ = fields[2].(int64)
		if generation <= 0 {
			return claimOwner{}, gap()
		}
	}
	if typ == "" || id == "" {
		return claimOwner{}, gap()
	}
	return claimOwner{store.StreamRef{Type: typ, ID: id}, generation}, nil
}

func (g *gateway) ownerPrefix(o claimOwner, ns string) fdb.Key {
	if ns == "" {
		return g.streamKey("owner", o.ref)
	}
	if o.generation == 0 {
		return g.streamKey("owner", o.ref, ns)
	}
	return g.streamKey("owner", o.ref, o.generation, ns)
}

func (g *gateway) ownerKey(o claimOwner, k cellatomic.Key) fdb.Key {
	return append(g.ownerPrefix(o, k.Namespace), tuple.Tuple{k.Value}.Pack()...)
}

func (g *gateway) epochKey(s cellatomic.Scope) fdb.Key {
	return g.streamKey("unique-generation", s.Stream, s.Namespace)
}

func epoch(raw []byte) (int64, error) {
	if raw == nil {
		return 0, nil
	}
	if len(raw) != 8 {
		return 0, gap()
	}
	n := int64(binary.BigEndian.Uint64(raw))
	if n <= 0 || n == math.MaxInt64 {
		return 0, gap()
	}
	return n, nil
}

func (g *gateway) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	if err := cellatomic.CheckLookup(r); err != nil {
		return nil, err
	}
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupUniqueResponse, error) {
		// Every shard has the same version. Any of them will do.
		c, err := readControl(tx.Get(g.controlKey(g.shard(store.StreamRef{Type: r.GetNamespace(), ID: r.GetValue()}))).MustGet())
		if err != nil {
			return nil, err
		}
		contract, err := g.contract(tx, c)
		if err != nil {
			return nil, err
		}
		namespace, err := contract.LookupNamespace(r.GetNamespace())
		if err != nil {
			return nil, err
		}
		raw := tx.Get(g.uniqueKey(namespace, r.GetValue())).MustGet()
		if raw == nil {
			return &v.LookupUniqueResponse{}, nil
		}
		o, err := unpackOwner(raw)
		if err != nil {
			return nil, err
		}
		dead := tx.Get(g.streamKey("unique-generation", o.ref, ""))
		generation, err := epoch(tx.Get(g.epochKey(cellatomic.Scope{Stream: o.ref, Namespace: namespace})).MustGet())
		if err != nil {
			return nil, err
		}
		if o.generation != generation || dead.MustGet() != nil {
			return &v.LookupUniqueResponse{}, nil
		}
		return v.LookupUniqueResponse_builder{StreamType: o.ref.Type, StreamId: o.ref.ID}.Build(), nil
	})
}

// stageClaims reads only explicitly addressed values and the generations
// of their owners and participants. All reads conflict with invalidation.
func (g *gateway) stageClaims(tx fdb.Transaction, r *v.CommitAtomicRequest) error {
	keys, reset := cellatomic.Targets(r)
	reads := make(map[cellatomic.Key]fdb.FutureByteSlice)
	for k := range keys {
		reads[k] = tx.Get(g.uniqueKey(k.Namespace, k.Value))
	}
	versions := make(map[cellatomic.Scope]fdb.FutureByteSlice)
	load := func(s cellatomic.Scope) {
		if versions[s] == nil {
			versions[s] = tx.Get(g.epochKey(s))
		}
	}
	for _, u := range r.GetUniques() {
		load(cellatomic.Scope{Stream: streamRef(r.GetDecisions()[u.GetStreamIndex()]), Namespace: u.GetNamespace()})
	}
	owners := make(map[cellatomic.Key]claimOwner)
	dead := make(map[store.StreamRef]fdb.FutureByteSlice)
	for k, f := range reads {
		raw := f.MustGet()
		if raw == nil {
			continue
		}
		o, err := unpackOwner(raw)
		if err != nil {
			return err
		}
		owners[k] = o
		load(cellatomic.Scope{Stream: o.ref, Namespace: k.Namespace})
		if dead[o.ref] == nil {
			dead[o.ref] = tx.Get(g.streamKey("unique-generation", o.ref, ""))
		}
	}
	generations := make(map[cellatomic.Scope]int64)
	for s, f := range versions {
		n, err := epoch(f.MustGet())
		if err != nil {
			return err
		}
		generations[s] = n
	}
	current := make(map[cellatomic.Key]store.StreamRef)
	for k, o := range owners {
		if o.generation == generations[cellatomic.Scope{Stream: o.ref, Namespace: k.Namespace}] && dead[o.ref].MustGet() == nil {
			current[k] = o.ref
		}
	}
	next, err := cellatomic.Changes(current, r)
	if err != nil {
		return err
	}
	for s := range reset {
		g.enqueueSweep(tx, claimOwner{s.Stream, generations[s]}, s.Namespace)
		generations[s]++
		tx.Set(g.epochKey(s), binary.BigEndian.AppendUint64(nil, uint64(generations[s])))
	}
	for k := range keys {
		before := owners[k]
		ref := next[k]
		after := claimOwner{ref, generations[cellatomic.Scope{Stream: ref, Namespace: k.Namespace}]}
		if before == after {
			continue
		}
		if before.ref.ID != "" {
			tx.Clear(g.ownerKey(before, k))
		}
		key := g.uniqueKey(k.Namespace, k.Value)
		if ref.ID == "" {
			tx.Clear(key)
		} else {
			tx.Set(key, after.pack())
			tx.Set(g.ownerKey(after, k), []byte{1})
		}
	}
	return nil
}
