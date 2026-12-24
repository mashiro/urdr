package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

// sqlBytes preserves an empty protobuf payload in a NOT NULL bytea.
func sqlBytes(data []byte) []byte {
	if data == nil {
		return []byte{}
	}
	return data
}

// CommitAtomic uses the same guarded batch for a single decision or a pair.
func (c *cell) CommitAtomic(ctx context.Context, req *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := cellatomic.Validate(req); err != nil {
		return nil, err
	}
	ds := req.GetDecisions()
	f := ds[0]
	if err := cellatomic.CheckCommit(f, c.source, c.tokens.Epoch()); err != nil {
		return nil, err
	}
	hash := sha256.Sum256(f.GetPayload())
	refs := make([]store.StreamRef, len(ds))
	for i, d := range ds {
		refs[i] = cellatomic.Ref(d)
	}
	key := decisionKey(refs[0], f.GetCommandId(), f.GetEphemeralOutcome())
	expires, err := cellatomic.OutcomeExpiry(f, c.db.now(), c.retention(f.GetEphemeralOutcome()))
	if err != nil {
		return c.refusedCommit(ctx, f, refs, err)
	}
	out := store.Outcome{Key: key, Epoch: c.tokens.Epoch(), Command: f.GetCommand(), RequestHash: hash[:], Rejection: f.GetRejection()}
	out.Expires = expires
	if f.GetPrepared() && f.HasDecideBefore() {
		out.DecideBefore = f.GetDecideBefore().AsTime()
	}
	a := store.Append{
		Outcome:      &out,
		TraceContext: f.GetTraceParent(),
		Metadata: store.Metadata{
			Command: f.GetCommand(),
			RunID:   f.GetRunId(),
			Origin:  store.Origin{CausedBy: f.GetCausedBy(), CorrelationID: f.GetCorrelationId(), Actor: f.GetActor()},
		},
	}
	for i, d := range ds {
		ref := refs[i]
		write := store.Write{Stream: ref, Expected: d.GetExpectedVersion()}
		for _, ev := range d.GetEvents() {
			write.Events = append(write.Events, store.NewEvent{Case: ev.GetEventCase(), Data: sqlBytes(ev.GetData())})
		}
		a.Writes = append(a.Writes, write)
		out.Streams = append(out.Streams, store.StreamVersion{Stream: ref, Version: write.Expected + uint64(len(write.Events)), Events: uint64(len(write.Events))})
		if s := d.GetSnapshot(); s != nil && 8+len(s.GetData()) <= 64<<10 {
			a.Snapshots = append(a.Snapshots, store.SnapshotWrite{Stream: ref, StateVersion: s.GetStateVersion(), Snapshot: store.Snapshot{Version: s.GetVersion(), Data: sqlBytes(s.GetData())}})
		}
	}
	for _, u := range req.GetUniques() {
		a.Uniques = append(a.Uniques, store.UniqueOp{Stream: refs[u.GetStreamIndex()], Namespace: u.GetNamespace(), Claim: u.GetClaim(), Release: u.GetRelease(), ReleaseAll: u.GetReleaseAll()})
	}
	c.purgeOutcomes(ctx)
	// Eventless decisions, including rejections, must check the deletion
	// marker and their versions in the same transaction as the outcome.
	records, err := c.db.appendBatch(ctx, a, f.GetPrepared())
	if err == nil && len(records) > 0 {
		for _, u := range a.Uniques {
			if u.ReleaseAll {
				c.nextSweep.Store(0)
				break
			}
		}
		for i, last := range out.Streams {
			for _, r := range records {
				if r.Stream == last.Stream && r.Version == last.Version {
					out.Streams[i].Seq = r.Seq
				}
			}
		}
	}
	replayed := errors.Is(err, store.ErrDuplicateCommand)
	if replayed {
		var taken *store.DuplicateCommandError
		if errors.As(err, &taken) {
			out = taken.Outcome
		} else {
			var found bool
			out, found, err = c.db.Outcome(ctx, key)
			if err == nil && !found && f.GetPrepared() && f.HasDecideBefore() {
				// Its time ended by the clock of the database.
				return nil, cellatomic.Unsettled()
			}
			if err != nil || !found {
				return nil, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
			}
		}
	} else if err != nil && strings.Contains(err.Error(), claimedLate) {
		return nil, cellatomic.Unsettled()
	} else if connect.CodeOf(err) == connect.CodeResourceExhausted {
		return nil, err
	} else if err != nil && c.db.IsUniqueViolation(err) {
		return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return nil, storageError(err)
	}
	return c.atomicResponse(out, refs, f.GetCommand(), hash[:], replayed)
}

// refusedCommit answers a commit that is not in time with the outcome of an
// earlier one, if the Cell still has it.
func (c *cell) refusedCommit(ctx context.Context, f *v.CommitDecisionRequest, refs []store.StreamRef, refused error) (*v.CommitAtomicResponse, error) {
	out, err := c.lookup(ctx, v.LookupDecisionRequest_builder{
		Command: f.GetCommand(), CommandId: f.GetCommandId(), Payload: f.GetPayload(), EphemeralOutcome: f.GetEphemeralOutcome(),
		Epoch: f.GetEpoch(), DecideBefore: f.GetDecideBefore(), Prepared: f.GetPrepared(),
	}.Build(), refs)
	if err == nil && out == nil {
		err = refused
	}
	return out, err
}

// lookup returns the outcome of a command on the streams, or nil when nothing
// was decided.
func (c *cell) lookup(ctx context.Context, r *v.LookupDecisionRequest, refs []store.StreamRef) (*v.CommitAtomicResponse, error) {
	hash := sha256.Sum256(r.GetPayload())
	recall := func(o store.Outcome) (*v.CommitAtomicResponse, error) {
		out, err := c.atomicResponse(o, refs, r.GetCommand(), hash[:], true)
		if !o.Expires.IsZero() && !c.db.now().Before(o.Expires) && (err != nil || !r.GetPrepared()) {
			// The command ID is free again. Only the request that has the
			// outcome still gets it.
			return nil, nil
		}
		return out, err
	}
	key := decisionKey(refs[0], r.GetCommandId(), r.GetEphemeralOutcome())
	o, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return nil, storageError(err)
	}
	if found {
		if out, err := recall(o); out != nil || err != nil {
			return out, err
		}
	}
	if err := cellatomic.CheckEpoch(r, c.tokens.Epoch()); err != nil {
		return nil, err
	}
	expired := cellatomic.CheckLookupWindow(r, c.db.now())
	if cellatomic.ReasonOf(expired) != cellatomic.ResendExpiredReason {
		return nil, expired
	}
	o, found, err = c.db.settled(ctx, key, r.GetDecideBefore().AsTime())
	if cellatomic.ReasonOf(err) != "" {
		return nil, err
	}
	if err != nil {
		return nil, storageError(err)
	}
	if found {
		if out, err := recall(o); out != nil || err != nil {
			return out, err
		}
	}
	return nil, expired
}

func (c *cell) atomicResponse(out store.Outcome, refs []store.StreamRef, name string, hash []byte, replayed bool) (*v.CommitAtomicResponse, error) {
	if name != out.Command || !bytes.Equal(hash, out.RequestHash) || len(out.Streams) != len(refs) {
		return nil, cellatomic.ReusedID()
	}
	versions := make([]uint64, len(refs))
	for i, ref := range refs {
		if out.Streams[i].Stream != ref {
			return nil, cellatomic.ReusedID()
		}
		versions[i] = out.Streams[i].Version
	}
	return v.CommitAtomicResponse_builder{Replayed: replayed, Versions: versions, Rejection: out.Rejection, Token: c.token(out), Epoch: out.Epoch}.Build(), nil
}

// token names the events of a recorded outcome. It carries the epoch of the
// commit, so that a replay after a restore does not look like a new command.
func (c *cell) token(out store.Outcome) string {
	written := make([]commandtoken.Range, len(out.Streams))
	for i, s := range out.Streams {
		last := store.EventKey{Shard: store.Shard(s.Stream, c.db.shards), Seq: s.Seq}
		written[i] = commandtoken.Appended(s.Stream, s.Version, s.Events, store.ScopePosition(c.source, last.String()))
	}
	return c.tokens.Issue(out.Epoch, written...)
}

// LookupAtomic recovers both stream versions from the first stream's outcome.
func (c *cell) LookupAtomic(ctx context.Context, r *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error) {
	refs, err := cellatomic.Lookup(r)
	if err != nil {
		return nil, err
	}
	f := r.GetFirst()
	if err := cellatomic.CheckSource(f, c.source); err != nil {
		return nil, err
	}
	out, err := c.lookup(ctx, f, refs)
	if err != nil {
		return nil, err
	}
	resp := v.LookupAtomicResponse_builder{Outcome: out}.Build()
	if out == nil {
		resp.SetUndecidedCommandId(cellatomic.Undecided(f))
	}
	return resp, nil
}

func (c *cell) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	if err := cellatomic.CheckLookup(r); err != nil {
		return nil, err
	}
	ref, ok, err := c.db.LookupUnique(ctx, r.GetNamespace(), r.GetValue())
	if err != nil {
		return nil, storageError(err)
	}
	if !ok {
		return &v.LookupUniqueResponse{}, nil
	}
	return v.LookupUniqueResponse_builder{StreamType: ref.Type, StreamId: ref.ID}.Build(), nil
}
