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

// atomicOutcome returns the outcome under the key, or nil for none. It must be
// of the command, or the ID was reused. An expired one counts only for the
// prepared request that it is of, until ClockSkew has passed.
func (c *Cluster) atomicOutcome(key outcomeKey, name string, hash [32]byte, second store.StreamRef, r cellatomic.PreparedWindow, lookup *v.LookupDecisionRequest) (*v.CommitAtomicResponse, error) {
	var missing error
	if cellatomic.WantsProof(lookup) && (c.deleted[key.stream] || c.deleted[second]) {
		missing = cellatomic.Deleted()
		refs := []store.StreamRef{key.stream}
		if second.Type != "" {
			refs = append(refs, second)
		}
		if proof, ok := c.proofs[cellatomic.ProofKey(lookup, lookup.GetEpoch(), refs)]; ok {
			return nil, cellatomic.ConfirmErased(lookup, refs, proof)
		}
	}
	prior, ok := c.outs[key]
	if !ok {
		return nil, missing
	}
	now := c.now()
	expired := !prior.expires.IsZero() && !now.Before(prior.expires)
	if expired && !now.Before(prior.expires.Add(cellatomic.ClockSkew)) {
		delete(c.outs, key)
		return nil, missing
	}
	same := prior.command == name && prior.hash == hash && prior.second == second
	if expired && (!same || !r.GetPrepared()) {
		return nil, missing
	}
	if !same {
		return nil, cellatomic.ReusedID()
	}
	// The command says nothing about a stream that is gone.
	if c.deleted[key.stream] || c.deleted[second] {
		return nil, cellatomic.Erased(lookup, prior.resp.GetEpoch(), prior.resp.GetVersions(), len(prior.resp.GetRejection()) > 0)
	}
	if until, later := cellatomic.Held(r, prior.expires); later {
		prior.expires = until
		c.outs[key] = prior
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
	if err := cellatomic.CheckSource(f, c.source); err != nil {
		return nil, err
	}
	out, err := c.atomicOutcome(outcomeKey{refs[0], f.GetCommandId(), f.GetEphemeralOutcome()}, f.GetCommand(), sha256.Sum256(f.GetPayload()), second, f, f)
	if err == nil && out == nil {
		if err = cellatomic.CheckEpoch(f, c.Epoch()); err == nil {
			err = cellatomic.CheckLookupWindow(f, c.now())
		}
	}
	if err != nil {
		return nil, err
	}
	resp := v.LookupAtomicResponse_builder{Outcome: out}.Build()
	if out == nil {
		resp.SetUndecidedCommandId(cellatomic.Undecided(f))
	}
	return resp, nil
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
	if err := cellatomic.CheckCommit(f, c.source, c.Epoch()); err != nil {
		return nil, err
	}
	if out, err := c.atomicOutcome(key, f.GetCommand(), hash, second, f, nil); err != nil || out != nil {
		return out, err
	}
	d := c.keeps
	if key.ephemeral && (d <= 0 || d > time.Hour) {
		d = time.Hour
	}
	expires, err := cellatomic.OutcomeExpiry(f, c.now(), d)
	if err != nil {
		return nil, err
	}
	contract, err := c.contract()
	if err != nil {
		return nil, err
	}
	if err := contract.Check(c.Epoch(), r); err != nil {
		return nil, err
	}
	r, outdated := contract.Stored(r)
	versions := make([]uint64, len(ds))
	for i, d := range ds {
		if c.deleted[cellatomic.Ref(d)] {
			return nil, cellatomic.Deleted()
		}
		if c.closed[cellatomic.Ref(d)] {
			return nil, cellatomic.Closing(cellatomic.Ref(d))
		}
		if uint64(len(c.streams[cellatomic.Ref(d)])) != d.GetExpectedVersion() {
			return nil, connect.NewError(connect.CodeAborted, "stale version")
		}
		versions[i] = d.GetExpectedVersion() + uint64(len(d.GetEvents()))
	}
	reads, err := contract.Reads(r)
	if err != nil {
		return nil, err
	}
	if err := c.checkReads(reads); err != nil {
		return nil, err
	}
	if len(r.GetUniques()) > 0 {
		if err := c.applyClaims(r); err != nil {
			return nil, err
		}
	}
	c.applyRows(proto.CloneOf(r), outdated)
	written := make([]commandtoken.Range, len(ds))
	for i, d := range ds {
		written[i] = c.appendDecision(d)
	}
	out := v.CommitAtomicResponse_builder{Versions: versions, Token: c.tokens.Issue(c.Epoch(), commandtoken.Expiry(c.now(), c.lifetime), written...), Epoch: c.Epoch(), Rejection: slices.Clone(f.GetRejection())}.Build()
	if f.GetPrepared() {
		refs := []store.StreamRef{key.stream}
		if len(ds) == 2 {
			refs = append(refs, second)
		}
		k := cellatomic.ProofKey(f, c.Epoch(), refs)
		c.proofs[k] = cellatomic.Proof(k, versions, len(f.GetRejection()) > 0)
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
