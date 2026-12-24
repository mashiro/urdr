package urdrtest

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

func (c *Cluster) lookup(key outcomeKey) (savedOutcome, bool) {
	prior, ok := c.outs[key]
	if ok && !prior.expires.IsZero() && !time.Now().Before(prior.expires) {
		delete(c.outs, key)
		return savedOutcome{}, false
	}
	return prior, ok
}

func (c *Cluster) atomicOutcome(key outcomeKey, name string, hash [32]byte, second store.StreamRef) (*v.CommitAtomicResponse, error) {
	prior, ok := c.lookup(key)
	if !ok {
		return nil, nil
	}
	if prior.command != name || prior.hash != hash || prior.second != second {
		return nil, cellatomic.ReusedID()
	}
	// The command says nothing about a stream that is gone.
	if c.deleted[key.stream] || c.deleted[second] {
		return nil, cellatomic.Deleted()
	}
	out := proto.CloneOf(prior.resp)
	out.SetReplayed(true)
	return out, nil
}

// LookupAtomic recovers a prior decision on an ordered stream pair.
func (c *Cluster) LookupAtomic(ctx context.Context, r *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	refs, err := cellatomic.Lookup(r)
	if err != nil {
		return nil, err
	}
	var second store.StreamRef
	if len(refs) == 2 {
		second = refs[1]
	}
	f := r.GetFirst()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	out, err := c.atomicOutcome(outcomeKey{refs[0], f.GetCommandId(), f.GetEphemeralOutcome()}, f.GetCommand(), sha256.Sum256(f.GetPayload()), second)
	if err != nil {
		return nil, err
	}
	return v.LookupAtomicResponse_builder{Outcome: out}.Build(), nil
}

// CommitAtomic validates every condition before modifying either stream.
func (c *Cluster) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := cellatomic.Validate(r); err != nil {
		return nil, err
	}
	ds := r.GetDecisions()
	f := ds[0]
	key := outcomeKey{cellatomic.Ref(f), f.GetCommandId(), f.GetEphemeralOutcome()}
	hash := sha256.Sum256(f.GetPayload())
	var second store.StreamRef
	if len(ds) == 2 {
		second = cellatomic.Ref(ds[1])
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckEpoch(c.Epoch(), ds...); err != nil {
		return nil, err
	}
	if out, err := c.atomicOutcome(key, f.GetCommand(), hash, second); err != nil || out != nil {
		return out, err
	}
	contract, err := c.contract()
	if err != nil {
		return nil, err
	}
	if err := contract.Check(c.Epoch(), r); err != nil {
		return nil, err
	}
	r = contract.Stored(r)
	versions := make([]uint64, len(ds))
	for i, d := range ds {
		if c.deleted[cellatomic.Ref(d)] {
			return nil, cellatomic.Deleted()
		}
		if uint64(len(c.streams[cellatomic.Ref(d)])) != d.GetExpectedVersion() {
			return nil, connect.NewError(connect.CodeAborted, "stale version")
		}
		versions[i] = d.GetExpectedVersion() + uint64(len(d.GetEvents()))
	}
	if len(r.GetUniques()) > 0 {
		if err := c.applyClaims(r); err != nil {
			return nil, err
		}
	}
	written := make([]commandtoken.Range, len(ds))
	for i, d := range ds {
		written[i] = c.appendDecision(d)
	}
	out := v.CommitAtomicResponse_builder{Versions: versions, Token: c.tokens.Issue(c.Epoch(), commandtoken.Expiry(time.Now(), c.lifetime), written...), Rejection: slices.Clone(f.GetRejection())}.Build()
	d := c.retention
	if key.ephemeral && (d <= 0 || d > time.Hour) {
		d = time.Hour
	}
	var expires time.Time
	if d > 0 {
		expires = time.Now().Add(d)
	}
	c.outs[key] = savedOutcome{expires: expires, command: f.GetCommand(), hash: hash, second: second, resp: proto.CloneOf(out)}
	return out, nil
}

// LookupUnique resolves a claim to its current stream.
func (c *Cluster) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := cellatomic.CheckLookup(r); err != nil {
		return nil, err
	}
	contract, err := c.contract()
	if err != nil {
		return nil, err
	}
	namespace, err := contract.LookupNamespace(r.GetNamespace())
	if err != nil {
		return nil, err
	}
	owner := c.owner(cellatomic.Key{Namespace: namespace, Value: r.GetValue()})
	return v.LookupUniqueResponse_builder{StreamType: owner.Type, StreamId: owner.ID}.Build(), nil
}
