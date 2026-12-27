package foundationdb

import (
	"context"
	"crypto/sha256"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

// pairDigest binds the second stream even when the caller chooses its ID
// independently of the serialized command. The first stream owns the key.
func pairDigest(second store.StreamRef, name string, payload []byte) []byte {
	sum := sha256.Sum256(tuple.Tuple{second.Type, second.ID, name, payload}.Pack())
	return sum[:]
}

// atomicOutcome uses the ordinary outcome key and format. An empty
// command name marks a pair and cannot collide with a single decision.
func (g *gateway) atomicOutcome(refs []store.StreamRef, raw []byte, name string, payload []byte, prepared bool) (*v.CommitAtomicResponse, error) {
	if len(refs) == 1 {
		out, err := g.outcome(refs[0], raw, name, payload, prepared)
		return cellatomic.Single(out), err
	}
	o, err := g.decodeOutcome(raw, "", pairDigest(refs[1], name, payload), prepared)
	if err != nil || o == nil {
		return nil, err
	}
	out := new(v.CommitAtomicResponse)
	if proto.Unmarshal(o.response, out) != nil || len(out.GetVersions()) != 2 || out.GetToken() != "" || o.second != refs[1] {
		return nil, gap()
	}
	token, err := o.token(g, refs, out.GetVersions())
	if err != nil {
		return nil, err
	}
	out.SetToken(token)
	out.SetReplayed(true)
	out.SetEpoch(o.epoch)
	return out, nil
}

func (g *gateway) LookupAtomic(ctx context.Context, r *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error) {
	refs, err := cellatomic.Lookup(r)
	if err != nil {
		return nil, err
	}
	f := r.GetFirst()
	if err := cellatomic.CheckSource(f, g.source); err != nil {
		return nil, err
	}
	var brief bool
	resp, err := read(ctx, g, func(tx fdb.ReadTransaction) (*v.LookupAtomicResponse, error) {
		brief = false
		raw := tx.Get(g.streamKey("outcome", cellatomic.Home(f, refs[0]), f.GetCommandId())).MustGet()
		if f.HasEffect() {
			out, err := g.effect(tx, raw, refs, f.GetCommand(), f.GetPayload())
			if err == nil && out == nil {
				err = cellatomic.CheckEpoch(f, g.log.Epoch())
			}
			return v.LookupAtomicResponse_builder{Outcome: out}.Build(), err
		}
		out, err := g.atomicOutcome(refs, raw, f.GetCommand(), f.GetPayload(), f.GetPrepared())
		if out != nil || cellatomic.WantsProof(f) && (err == nil || cellatomic.IDReused(err)) {
			for _, ref := range refs {
				if !gone(tx.Get(g.streamKey("head", ref)).MustGet()) {
					continue
				}
				if cellatomic.WantsProof(f) {
					if proof := g.confirmErased(tx, f, refs); proof != nil {
						return nil, proof
					}
				}
				if out != nil {
					return nil, cellatomic.Erased(f, out.GetEpoch(), out.GetVersions(), len(out.GetRejection()) > 0)
				}
				if err == nil {
					return nil, cellatomic.Deleted()
				}
				break
			}
		}
		if err == nil && out == nil {
			if err = cellatomic.CheckEpoch(f, g.log.Epoch()); err == nil {
				err = cellatomic.CheckLookupWindow(f, g.clockNow())
			}
		}
		if err != nil {
			return nil, err
		}
		resp := v.LookupAtomicResponse_builder{Outcome: out}.Build()
		if out == nil {
			resp.SetUndecidedCommandId(cellatomic.Undecided(f))
			return resp, nil
		}
		_, brief, err = heldUntil(raw, f)
		return resp, err
	})
	if err == nil && brief {
		out, err := g.found(ctx, refs, f)
		if err != nil {
			return nil, err
		}
		return v.LookupAtomicResponse_builder{Outcome: out}.Build(), nil
	}
	if cellatomic.ReasonOf(err) == cellatomic.ResendExpiredReason {
		out, unsettled := g.settled(ctx, refs, f)
		if out != nil || unsettled != nil {
			return v.LookupAtomicResponse_builder{Outcome: out}.Build(), unsettled
		}
	}
	return resp, err
}

func (c *client) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if c.outcomeRetention > 0 || len(r.GetDecisions()) > 0 && r.GetDecisions()[0].GetEphemeralOutcome() {
		c.maybePurgeOutcomes()
	}
	if len(r.GetDecisions()) != 1 || len(r.GetUniques())+len(r.GetReads()) > 0 {
		return c.gateway.CommitAtomic(ctx, r)
	}
	if err := cellatomic.Validate(r); err != nil {
		return nil, err
	}
	out, err := c.commit(ctx, r.GetDecisions()[0], r.GetRows())
	return cellatomic.Single(out), err
}

// CommitAtomic uses a separate transaction. A pair and claims never join a
// packet of independent commands. All reads precede the shared versionstamp.
func (g *gateway) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := cellatomic.Validate(r); err != nil {
		return nil, err
	}
	ds := r.GetDecisions()
	refs := make([]store.StreamRef, len(ds))
	var counts [2]uint16
	for i, d := range ds {
		if err := g.validateDecision(d); err != nil {
			return nil, g.refuse(ctx, err)
		}
		refs[i] = streamRef(d)
		counts[i] = uint16(len(d.GetEvents()))
	}
	f := ds[0]
	home := cellatomic.Home(f, refs[0])
	key := g.streamKey("outcome", home, f.GetCommandId())
	var future fdb.FutureKey
	var expires time.Time
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.CommitAtomicResponse, error) {
		future = nil
		expires = g.tokenExpiry()
		admission := g.admit(tx, refs...)
		old := tx.Get(key)
		var heads [2]fdb.FutureByteSlice
		for i, ref := range refs {
			heads[i] = tx.Get(g.streamKey("head", ref))
		}
		c, err := admission.wait()
		if err != nil {
			return nil, err
		}
		if f.HasEffect() {
			if prior, err := g.effect(tx, old.MustGet(), refs, f.GetCommand(), f.GetPayload()); err != nil || prior != nil {
				return prior, err
			}
		}
		var prior *v.CommitAtomicResponse
		if !f.HasEffect() {
			if prior, err = g.atomicOutcome(refs, old.MustGet(), f.GetCommand(), f.GetPayload(), f.GetPrepared()); err != nil {
				return nil, err
			}
		}
		for i := range refs {
			if gone(heads[i].MustGet()) {
				return nil, cellatomic.Deleted()
			}
		}
		if prior != nil {
			if _, err := g.hold(tx, refs[0], old.MustGet(), f.GetCommandId(), f); err != nil {
				return nil, err
			}
			return prior, nil
		}
		for i, ref := range refs {
			if err := refusal(ref, heads[i].MustGet()); err != nil {
				return nil, err
			}
		}
		contract, err := g.contract(tx, c)
		if err != nil {
			return nil, err
		}
		if err := contract.Check(c.epoch, r); err != nil {
			return nil, err
		}
		versions := make([]uint64, len(ds))
		for i, d := range ds {
			current, err := g.headNumber(heads[i].MustGet())
			if err != nil {
				return nil, err
			}
			if current != d.GetExpectedVersion() {
				return nil, connect.NewError(connect.CodeAborted, "stale version")
			}
			versions[i] = current + uint64(counts[i])
		}
		if err := g.checkReads(tx, contract, r); err != nil {
			return nil, err
		}
		if len(r.GetUniques()) != 0 {
			stored, _ := contract.Stored(r)
			if err := g.stageClaims(tx, stored); err != nil {
				return nil, err
			}
		}
		if err := g.writeRows(tx, g.readRows(tx, contract, r.GetRows(), ds...)); err != nil {
			return nil, err
		}
		if counts[0]+counts[1] > 0 {
			future = tx.GetVersionstamp()
		}
		head := g.streamKey("head", refs[0])
		if len(ds) == 1 {
			one, err := g.stageStamped(tx, g.shard(refs[0]), f, head, key, heads[0].MustGet(), 0, expires)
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
			if _, err := g.stageStamped(tx, g.shard(refs[i]), d, head, nil, heads[i].MustGet(), base, expires); err != nil {
				return nil, err
			}
			base += counts[i]
		}
		result := v.CommitAtomicResponse_builder{Versions: versions, Rejection: f.GetRejection()}.Build()
		expiry, err := g.outcomeExpiry(f)
		if err != nil {
			return nil, err
		}
		var raw []byte
		if f.HasEffect() {
			raw, err = g.encodeEffect(f, counts, versions, expiry, expires, refs)
		} else {
			raw, err = g.encodeOutcome("", pairDigest(refs[1], f.GetCommand(), f.GetPayload()), counts, result, expiry, expires, refs[1])
		}
		if err != nil {
			return nil, err
		}
		result.SetEpoch(g.log.Epoch())
		g.saveProof(tx, f, refs, versions)
		if expiry > 0 {
			tx.Set(g.outcomeExpiryKey(g.shard(home), expiry, home, f.GetCommandId()), nil)
		}
		if base == 0 {
			tx.Set(key, append(make([]byte, 12), raw...))
			result.SetToken(g.tokens.Issue(g.log.Epoch(), expires))
		} else {
			stampedValue(tx, key, base-1, raw)
		}
		return result, nil
	})
	if err != nil {
		return g.refused(ctx, refs, f, err)
	}
	if future == nil {
		return out, nil
	}
	stamp, err := future.Get()
	if err != nil || len(stamp) != 10 {
		return nil, connect.NewError(connect.CodeUnavailable, "unresolved commit stamp")
	}
	written := make([]commandtoken.Range, len(refs))
	var end uint16
	for i, ref := range refs {
		end += counts[i]
		written[i] = g.written(ref, out.GetVersions()[i], counts[i], stamp, end-1)
	}
	out.SetToken(g.tokens.Issue(g.log.Epoch(), expires, written...))
	return out, nil
}
