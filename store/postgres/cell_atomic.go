package postgres

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// sqlBytes preserves an empty protobuf payload in a NOT NULL bytea.
func sqlBytes(data []byte) []byte {
	if data == nil {
		return []byte{}
	}
	return data
}

func uniqueOps(r *v.CommitAtomicRequest) []store.UniqueOp {
	var ops []store.UniqueOp
	for _, u := range r.GetUniques() {
		ops = append(ops, store.UniqueOp{Stream: cellatomic.Ref(r.GetDecisions()[u.GetStreamIndex()]), Namespace: u.GetNamespace(),
			Claim: u.GetClaim(), Release: u.GetRelease(), ReleaseAll: u.GetReleaseAll()})
	}
	return ops
}

// append stores what the active emission contract allows. A refusal comes
// after the saved outcome of the same command.
func (c *cell) append(ctx context.Context, req *v.CommitAtomicRequest, a store.Append) ([]store.Record, error) {
	var records []store.Record
	err := c.emission.current(ctx, func(d *emission.Definition) error {
		if refusal := d.Check(c.tokens.Epoch(), req); refusal != nil {
			var shards []int16
			for _, w := range a.Writes {
				shards = append(shards, store.Shard(w.Stream, c.db.shards))
			}
			if err := c.emission.verify(ctx, d, shards); err != nil {
				return err
			}
			if _, found, err := c.db.Outcome(ctx, a.Outcome.Key, a.Retention); err != nil || found {
				return cmp.Or(err, store.ErrDuplicateCommand)
			}
			return refusal
		}
		a.Uniques, a.Emission = uniqueOps(d.Stored(req)), d.Version()
		var err error
		records, err = c.db.AppendBatch(ctx, a)
		return err
	})
	return records, err
}

// CommitAtomic uses the same guarded batch for a single decision or a pair.
func (c *cell) CommitAtomic(ctx context.Context, req *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := cellatomic.Validate(req); err != nil {
		return nil, err
	}
	ds := req.GetDecisions()
	if err := emission.CheckEpoch(c.tokens.Epoch(), ds...); err != nil {
		return nil, err
	}
	f := ds[0]
	hash := sha256.Sum256(f.GetPayload())
	key := decisionKey(cellatomic.Ref(f), f.GetCommandId(), f.GetEphemeralOutcome())
	out := store.Outcome{Key: key, Epoch: c.tokens.Epoch(), Command: f.GetCommand(), RequestHash: hash[:], Rejection: f.GetRejection()}
	a := store.Append{
		Outcome:      &out,
		Retention:    c.retention(f.GetEphemeralOutcome()),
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
	c.purgeOutcomes(ctx)
	// Eventless decisions, including rejections, must check the deletion
	// marker and their versions in the same transaction as the outcome.
	records, err := c.append(ctx, req, a)
	if err == nil && len(records) > 0 {
		for _, u := range req.GetUniques() {
			if u.GetReleaseAll() {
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
			out, found, err = c.db.Outcome(ctx, key, a.Retention)
			if err != nil || !found {
				return nil, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
			}
		}
	} else if err != nil && connect.CodeOf(err) != connect.CodeUnknown {
		return nil, err
	} else if err != nil && c.db.IsUniqueViolation(err) {
		return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return nil, storageError(err)
	}
	return c.atomicResponse(ctx, out, refs, f.GetCommand(), hash[:], replayed)
}

func (c *cell) atomicResponse(ctx context.Context, out store.Outcome, refs []store.StreamRef, name string, hash []byte, replayed bool) (*v.CommitAtomicResponse, error) {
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
	if replayed {
		if err := c.checkDeleted(ctx, refs...); err != nil {
			return nil, err
		}
	}
	return v.CommitAtomicResponse_builder{Replayed: replayed, Versions: versions, Rejection: out.Rejection, Token: c.token(out)}.Build(), nil
}

// checkDeleted keeps a saved outcome from speaking for a stream that is gone.
// A deletion lasts, so that it can be read after the outcome.
func (c *cell) checkDeleted(ctx context.Context, refs ...store.StreamRef) error {
	for _, ref := range refs {
		var deleted bool
		err := c.db.pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3)",
			store.Shard(ref, c.db.shards), ref.Type, ref.ID).Scan(&deleted)
		if err != nil {
			return storageError(err)
		}
		if deleted {
			return cellatomic.Deleted()
		}
	}
	return nil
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
	key := decisionKey(refs[0], f.GetCommandId(), f.GetEphemeralOutcome())
	out, found, err := c.db.Outcome(ctx, key, c.retention(f.GetEphemeralOutcome()))
	if err != nil {
		return nil, storageError(err)
	}
	if !found {
		return &v.LookupAtomicResponse{}, nil
	}
	hash := sha256.Sum256(f.GetPayload())
	resp, err := c.atomicResponse(ctx, out, refs, f.GetCommand(), hash[:], true)
	if err != nil {
		return nil, err
	}
	return v.LookupAtomicResponse_builder{Outcome: resp}.Build(), nil
}

func (c *cell) LookupUnique(ctx context.Context, r *v.LookupUniqueRequest) (*v.LookupUniqueResponse, error) {
	if err := cellatomic.CheckLookup(r); err != nil {
		return nil, err
	}
	var owner store.StreamRef
	err := c.emission.current(ctx, func(d *emission.Definition) error {
		namespace, refusal := d.LookupNamespace(r.GetNamespace())
		ref, version, err := c.db.LookupUnique(ctx, namespace, r.GetValue())
		if err != nil {
			return storageError(err)
		}
		if version != d.Version() {
			return errEmissionChanged
		}
		owner = ref
		return refusal
	})
	if err != nil {
		return nil, err
	}
	return v.LookupUniqueResponse_builder{StreamType: owner.Type, StreamId: owner.ID}.Build(), nil
}
