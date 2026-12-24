package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"time"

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
	key := decisionKey(cellatomic.Ref(f), f.GetCommandId(), f.GetEphemeralOutcome())
	expires, err := cellatomic.OutcomeExpiry(f, time.Now(), c.retention(f.GetEphemeralOutcome()))
	if err != nil {
		return c.expiredCommit(ctx, req, key, err)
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
	refs := make([]store.StreamRef, len(ds))
	for i, d := range ds {
		ref := cellatomic.Ref(d)
		refs[i] = ref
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
	records, err := c.db.AppendBatch(ctx, a)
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
			if err != nil || !found {
				return nil, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
			}
		}
	} else if connect.CodeOf(err) == connect.CodeResourceExhausted {
		return nil, err
	} else if err != nil && c.db.IsUniqueViolation(err) {
		return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return nil, storageError(err)
	}
	return c.atomicResponse(out, refs, f.GetCommand(), hash[:], replayed)
}

// expiredCommit answers a commit that comes too late for its request with the
// outcome of an earlier one, if the Cell still has it.
func (c *cell) expiredCommit(ctx context.Context, req *v.CommitAtomicRequest, key string, refused error) (*v.CommitAtomicResponse, error) {
	out, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return nil, storageError(err)
	}
	if !found {
		return nil, refused
	}
	refs := make([]store.StreamRef, len(req.GetDecisions()))
	for i, d := range req.GetDecisions() {
		refs[i] = cellatomic.Ref(d)
	}
	f := req.GetDecisions()[0]
	hash := sha256.Sum256(f.GetPayload())
	return c.atomicResponse(out, refs, f.GetCommand(), hash[:], true)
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
	key := decisionKey(refs[0], f.GetCommandId(), f.GetEphemeralOutcome())
	out, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return nil, storageError(err)
	}
	if !found {
		if err := cellatomic.CheckEpoch(f, c.tokens.Epoch()); err != nil {
			return nil, err
		}
		if err := cellatomic.CheckLookupWindow(f, time.Now()); err != nil {
			return nil, err
		}
		return &v.LookupAtomicResponse{}, nil
	}
	hash := sha256.Sum256(f.GetPayload())
	resp, err := c.atomicResponse(out, refs, f.GetCommand(), hash[:], true)
	if err != nil {
		return nil, err
	}
	return v.LookupAtomicResponse_builder{Outcome: resp}.Build(), nil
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
