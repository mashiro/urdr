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

// outcomeRequest is a commit or a lookup.
type outcomeRequest interface {
	HasEffect() bool
	GetCommand() string
	GetCommandId() string
	GetPayload() []byte
	GetEphemeralOutcome() bool
}

func keyOf(r outcomeRequest, first store.StreamRef) outcomeKey {
	return outcomeKey{cellatomic.Home(r, first), r.GetCommandId(), r.GetEphemeralOutcome()}
}

func (c *Cluster) anyDeleted(refs []store.StreamRef) bool {
	return slices.ContainsFunc(refs, func(ref store.StreamRef) bool { return c.deleted[ref] })
}

// atomicOutcome returns the outcome for a request on the streams, or nil for
// none. It must be of the command, or the ID was reused. That of an effect can
// be of another one. An expired one does not count.
func (c *Cluster) atomicOutcome(r outcomeRequest, refs []store.StreamRef) (*v.CommitAtomicResponse, error) {
	key := keyOf(r, refs[0])
	prior, ok := c.outs[key]
	if !ok {
		return nil, nil
	}
	// The outcome of an effect stays here forever. The other Cells remove it only
	// when nobody asks for it any more.
	if !r.HasEffect() && !prior.expires.IsZero() && !c.now().Before(prior.expires) {
		delete(c.outs, key)
		return nil, nil
	}
	same := prior.command == r.GetCommand() && prior.hash == sha256.Sum256(r.GetPayload()) && slices.Equal(prior.refs, refs)
	if !same && !r.HasEffect() {
		return nil, cellatomic.ReusedID()
	}
	// The command says nothing about a stream that is gone.
	if c.anyDeleted(prior.refs) {
		return nil, cellatomic.Deleted()
	}
	out := proto.CloneOf(prior.resp)
	out.SetReplayed(true)
	if !same {
		out.SetAdopted(cellatomic.Adopted(prior.command, prior.refs, out.GetVersions()))
	}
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
	f := r.GetFirst()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := cellatomic.CheckSource(f, c.source); err != nil {
		return nil, err
	}
	out, err := c.atomicOutcome(f, refs)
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
	refs := make([]store.StreamRef, len(ds))
	for i, d := range ds {
		refs[i] = cellatomic.Ref(d)
	}
	if f.HasEffect() {
		if _, _, err := c.place(f.GetEffect().GetPosition()); err != nil {
			return nil, c.refuse(ctx, err)
		}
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
	if out, err := c.atomicOutcome(f, refs); err != nil || out != nil {
		return out, err
	}
	d := c.keeps
	if f.GetEphemeralOutcome() && (d <= 0 || d > time.Hour) {
		d = time.Hour
	}
	expires := cellatomic.OutcomeExpiry(f, c.now(), d)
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
	c.outs[keyOf(f, refs[0])] = savedOutcome{expires: expires, command: f.GetCommand(), hash: sha256.Sum256(f.GetPayload()), refs: refs, resp: proto.CloneOf(out)}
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
