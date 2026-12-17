package main

import (
	"bytes"
	"math"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/store"
)

const ownerBuckets = 4096

type ownerRoute struct {
	bucket     int
	source     string
	generation uint64
}

// route uses only immutable startup configuration, never the guard itself.
func (g *gateway) route(id string) ownerRoute {
	if g.generation == 0 {
		return ownerRoute{}
	}
	ref := store.StreamRef{Type: g.typ, ID: id}
	return ownerRoute{int(store.Shard(ref, ownerBuckets)), g.source, g.generation}
}

func (g *gateway) guardKey(r ownerRoute) fdb.Key { return g.key("guard", r.bucket) }

func (r ownerRoute) encode(active bool) []byte {
	return tuple.Tuple{r.bucket, r.source, r.generation, active}.Pack()
}

func fenced() error {
	return connect.NewError(connect.CodeFailedPrecondition, "bucket ownership unavailable")
}

func (g *gateway) matches(r ownerRoute) bool {
	return r.source == g.source && r.generation == g.generation && r.generation > 0 && r.generation < math.MaxInt64 && r.bucket >= 0 && r.bucket < ownerBuckets
}

func (g *gateway) checkOwner(tx fdb.ReadTransaction, r ownerRoute) error {
	if g.generation == 0 && r == (ownerRoute{}) {
		return nil
	}
	// A snapshot here would allow a racing freeze to miss the writer.
	raw := tx.Get(g.guardKey(r)).MustGet()
	if !g.matches(r) || !bytes.Equal(raw, r.encode(true)) {
		return fenced()
	}
	return nil
}

// historyOrigin resolves one verified cut from local immutable evidence.
// A nil source means the whole stream belongs to this cell.
type historyOrigin struct {
	source  *gateway
	stage   fdb.Key
	through uint64
}

func (g *gateway) historyOrigin(tx fdb.ReadTransaction, id string) (historyOrigin, error) {
	if g.generation == 0 {
		return historyOrigin{}, nil
	}
	r := g.route(id)
	raw := tx.Get(g.key("origin", r.bucket)).MustGet()
	if raw == nil {
		return historyOrigin{}, nil
	}
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) != 3 {
		return historyOrigin{}, gap()
	}
	guard, _ := fields[0].([]byte)
	source, _ := fields[1].(string)
	width, _ := fields[2].(int64)
	if !bytes.Equal(guard, r.encode(true)) || !valid(source) || source == g.source || width < 1 || width > maxShards {
		return historyOrigin{}, gap()
	}
	old := &gateway{domain: g.domain, typ: g.typ, source: source, shards: int(width)}
	stage := g.key("stage", r.bucket, "rows")
	// Staged rows retain layout 2 even though the source has no active generation here.
	through, err := number(tx.Get(append(stage, old.familyKey("head", id)...)).MustGet())
	return historyOrigin{old, stage, through}, err
}
