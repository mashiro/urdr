//go:build fdb

package fdbcell

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
	"google.golang.org/protobuf/proto"
)

func (g *gateway) acceptsAtomic(typ, id string) bool {
	return g.accepts(store.StreamRef{Type: typ, ID: id})
}

// pairDigest binds the second stream even when the caller chooses its ID
// independently of the serialized command. The first stream owns the key.
func pairDigest(second store.StreamRef, name string, payload []byte) []byte {
	sum := sha256.Sum256(tuple.Tuple{second.Type, second.ID, name, payload}.Pack())
	return sum[:]
}

func (g *gateway) pairToken(refs []store.StreamRef, stamp []byte, counts [2]uint16) string {
	var last [2]string
	var end uint16
	for i, n := range counts {
		if n > 0 {
			end += n
			last[i] = g.token(g.shard(refs[i]), binary.BigEndian.AppendUint16(stamp[:10:10], end-1))
		}
	}
	if len(refs) == 1 {
		return last[0]
	}
	return cellatomic.Join(last[0], last[1], g.shard(refs[0]) == g.shard(refs[1]))
}

// atomicOutcome uses the ordinary outcome key and expiry tuple. An empty
// command name marks a pair and cannot collide with a single decision.
func (g *gateway) atomicOutcome(refs []store.StreamRef, raw []byte, name string, payload []byte) (*v.CommitAtomicResponse, error) {
	if len(refs) == 1 {
		out, err := g.outcome(g.shard(refs[0]), raw, name, payload)
		return cellatomic.Single(out), err
	}
	if raw == nil || outcomeExpired(raw, g.clockNow()) {
		return nil, nil
	}
	if len(raw) < 12 {
		return nil, gap()
	}
	fields, err := tuple.Unpack(raw[12:])
	if err != nil || len(fields) != 4 && len(fields) != 3 {
		return nil, gap()
	}
	digest, ok := fields[1].([]byte)
	data, valid := fields[2].([]byte)
	if !ok || !valid {
		return nil, gap()
	}
	if fields[0] != "" || !bytes.Equal(digest, pairDigest(refs[1], name, payload)) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID reused")
	}
	out := new(v.CommitAtomicResponse)
	if len(data) < 4 || proto.Unmarshal(data[4:], out) != nil || len(out.GetVersions()) != 2 {
		return nil, gap()
	}
	counts := [2]uint16{binary.BigEndian.Uint16(data), binary.BigEndian.Uint16(data[2:])}
	if int(counts[0])+int(counts[1]) > 256 {
		return nil, gap()
	}
	out.SetToken(g.pairToken(refs, raw, counts))
	out.SetReplayed(true)
	return out, nil
}

func (g *gateway) LookupAtomic(ctx context.Context, r *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error) {
	refs, err := cellatomic.Lookup(r, g.acceptsAtomic)
	if err != nil {
		return nil, err
	}
	f := r.GetFirst()
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*v.LookupAtomicResponse, error) {
		raw := tx.Get(g.streamKey("outcome", refs[0], f.GetCommandId())).MustGet()
		out, err := g.atomicOutcome(refs, raw, f.GetCommand(), f.GetPayload())
		if err != nil {
			return nil, err
		}
		return v.LookupAtomicResponse_builder{Outcome: out}.Build(), nil
	})
}

func (c *client) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if c.outcomeRetention > 0 || len(r.GetDecisions()) > 0 && r.GetDecisions()[0].GetEphemeralOutcome() {
		c.maybePurgeOutcomes()
	}
	return c.gateway.CommitAtomic(ctx, r)
}

// CommitAtomic uses a separate transaction. It never joins a packet of
// independent commands. All reads precede the shared versionstamp.
func (g *gateway) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := cellatomic.Validate(r, g.acceptsAtomic); err != nil {
		return nil, err
	}
	ds := r.GetDecisions()
	refs := make([]store.StreamRef, len(ds))
	var counts [2]uint16
	for i, d := range ds {
		if err := g.validateDecision(d); err != nil {
			return nil, err
		}
		refs[i] = streamRef(d)
		counts[i] = uint16(len(d.GetEvents()))
	}
	f := ds[0]
	key := g.streamKey("outcome", refs[0], f.GetCommandId())
	var future fdb.FutureKey
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitAtomicResponse, error) {
		future = nil
		audit := tx.Snapshot().Get(g.auditKey())
		old := tx.Get(key)
		var heads [2]fdb.FutureByteSlice
		for i, ref := range refs {
			heads[i] = tx.Get(g.streamKey("head", ref))
		}
		if string(audit.MustGet()) == "halt" {
			return nil, errAuditHalted
		}
		if prior, err := g.atomicOutcome(refs, old.MustGet(), f.GetCommand(), f.GetPayload()); err != nil || prior != nil {
			return prior, err
		}
		versions := make([]uint64, len(ds))
		for i, d := range ds {
			raw := heads[i].MustGet()
			if string(raw) == deletedHead {
				return nil, cellatomic.Deleted()
			}
			current, err := g.headNumber(raw)
			if err != nil {
				return nil, err
			}
			if current != d.GetExpectedVersion() {
				return nil, connect.NewError(connect.CodeAborted, "stale version")
			}
			versions[i] = current + uint64(counts[i])
		}
		if len(r.GetUniques()) != 0 {
			if err := g.stageClaims(tx, r); err != nil {
				return nil, err
			}
		}
		if counts[0]+counts[1] > 0 {
			future = tx.GetVersionstamp()
		}
		head := g.streamKey("head", refs[0])
		if len(ds) == 1 {
			one, err := g.stageStamped(tx, g.shard(refs[0]), f, head, key, heads[0].MustGet(), 0)
			return cellatomic.Single(one), err
		}
		var base uint16
		for i, d := range ds {
			if i > 0 && counts[i] == 0 {
				continue
			}
			if i > 0 {
				head = g.streamKey("head", refs[i])
			}
			if _, err := g.stageStamped(tx, g.shard(refs[i]), d, head, nil, heads[i].MustGet(), base); err != nil {
				return nil, err
			}
			base += counts[i]
		}
		result := v.CommitAtomicResponse_builder{Versions: versions, Rejection: f.GetRejection()}.Build()
		data, err := proto.Marshal(result)
		if err != nil {
			return nil, err
		}
		prefix := binary.BigEndian.AppendUint16(nil, counts[0])
		prefix = binary.BigEndian.AppendUint16(prefix, counts[1])
		fields := tuple.Tuple{"", pairDigest(refs[1], f.GetCommand(), f.GetPayload()), append(prefix, data...)}
		if expiry := g.outcomeExpiry(f.GetEphemeralOutcome()); expiry > 0 {
			fields = append(fields, expiry)
			tx.Set(g.outcomeExpiryKey(g.shard(refs[0]), expiry, refs[0], f.GetCommandId()), nil)
		}
		raw := fields.Pack()
		if len(raw)+12 > maxValue {
			return nil, invalid()
		}
		if base == 0 {
			tx.Set(key, append(make([]byte, 12), raw...))
		} else {
			stampedValue(tx, key, base-1, raw)
		}
		return result, nil
	})
	if err != nil || future == nil {
		return out, err
	}
	stamp, err := future.Get()
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeUnavailable, "unresolved commit stamp")
	}
	out.SetToken(g.pairToken(refs, stamp, counts))
	return out, nil
}
