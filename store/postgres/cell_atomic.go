package postgres

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"slices"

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
func (c *cell) append(ctx context.Context, req *v.CommitAtomicRequest, a appendRequest) ([]event, error) {
	var records []event
	err := c.emission.current(ctx, func(d *emission.Definition) error {
		if refusal := d.Check(c.Epoch(), req); refusal != nil {
			var shards []int16
			for _, w := range a.Writes {
				shards = append(shards, c.db.shard(w.Stream))
			}
			if err := c.emission.verify(ctx, d, shards); err != nil {
				return err
			}
			if _, found, err := c.db.Outcome(ctx, a.Outcome.Key); err != nil || found {
				return cmp.Or(err, errDuplicateCommand)
			}
			return refusal
		}
		reads, err := d.Reads(req)
		if err != nil {
			return err
		}
		stored, outdated := d.Stored(req)
		a.Uniques, a.Rows, a.Outdated, a.Reads, a.Emission = uniqueOps(stored), stored, outdated, reads, d.Version()
		records, err = c.db.AppendBatch(ctx, a)
		return err
	})
	if errors.Is(err, errDeleted) {
		return nil, cellatomic.Deleted()
	}
	return records, err
}

// CommitAtomic uses the same guarded batch for a single decision or a pair.
func (c *cell) CommitAtomic(ctx context.Context, req *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if err := cellatomic.Validate(req); err != nil {
		return nil, err
	}
	ds := req.GetDecisions()
	if err := emission.CheckEpoch(c.Epoch(), ds...); err != nil {
		return nil, err
	}
	f := ds[0]
	if err := cellatomic.CheckCommit(f, c.source, c.tokens.Epoch()); err != nil {
		return nil, err
	}
	hash := sha256.Sum256(f.GetPayload())
	refs := make([]store.StreamRef, len(ds))
	for i, d := range ds {
		refs[i] = cellatomic.Ref(d)
	}
	key := decisionKey(cellatomic.Home(f, refs[0]), f.GetCommandId(), f.GetEphemeralOutcome())
	out := outcome{Key: key, Epoch: c.tokens.Epoch(), Command: f.GetCommand(), RequestHash: hash[:], Rejection: f.GetRejection()}
	out.Expires = cellatomic.OutcomeExpiry(f, c.db.now(), c.retention(f.GetEphemeralOutcome()))
	out.TokenExpires = commandtoken.Expiry(c.db.recordedNow(), c.db.tokenLifetime)
	if f.HasEffect() {
		event, err := c.eventKey(f.GetEffect().GetPosition())
		if err != nil {
			return nil, c.refuse(ctx, err)
		}
		out.Source = &effectSource{Event: event, ProcessingID: f.GetEffect().GetProcessingId()}
	}
	a := appendRequest{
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
		write := streamAppend{Stream: ref, Expected: d.GetExpectedVersion()}
		for _, ev := range d.GetEvents() {
			write.Events = append(write.Events, store.NewEvent{Case: ev.GetEventCase(), Data: sqlBytes(ev.GetData())})
		}
		a.Writes = append(a.Writes, write)
		out.Streams = append(out.Streams, streamVersion{Stream: ref, Version: write.Expected + uint64(len(write.Events)), Events: uint64(len(write.Events))})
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
	replayed := errors.Is(err, errDuplicateCommand)
	if replayed {
		if out, err = c.duplicateOutcome(ctx, err, key); err != nil {
			return nil, err
		}
	} else if err != nil && connect.CodeOf(err) != connect.CodeUnknown {
		return nil, err
	} else if err != nil && c.db.IsUniqueViolation(err) {
		return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return nil, storageError(err)
	}
	return c.atomicResponse(ctx, out, refs, f.GetCommand(), hash[:], f.HasEffect(), replayed)
}

// lookup returns the outcome of a command on the streams, or nil when nothing
// was decided.
func (c *cell) lookup(ctx context.Context, r *v.LookupDecisionRequest, refs []store.StreamRef) (*v.CommitAtomicResponse, error) {
	hash := sha256.Sum256(r.GetPayload())
	o, found, err := c.db.Outcome(ctx, decisionKey(cellatomic.Home(r, refs[0]), r.GetCommandId(), r.GetEphemeralOutcome()))
	if err != nil {
		return nil, storageError(err)
	}
	// The command ID is free again once its outcome has expired.
	if found && (r.HasEffect() || o.Expires.IsZero() || c.db.now().Before(o.Expires)) {
		return c.atomicResponse(ctx, o, refs, r.GetCommand(), hash[:], r.HasEffect(), true)
	}
	return nil, nil
}

// duplicateOutcome returns the recorded outcome of a command from the error of
// its append. An append that could not read the outcome needs another query,
// and a restore can come before it.
func (c *cell) duplicateOutcome(ctx context.Context, duplicate error, key string) (outcome, error) {
	var taken *duplicateCommandError
	if errors.As(duplicate, &taken) {
		return taken.Outcome, nil
	}
	out, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return outcome{}, storageError(err)
	}
	if !found {
		return outcome{}, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
	}
	return out, nil
}

// atomicResponse answers a request on the streams with an outcome. It must be of
// that command, except for an effect, which can have another one.
func (c *cell) atomicResponse(ctx context.Context, out outcome, refs []store.StreamRef, name string, hash []byte, effect, replayed bool) (*v.CommitAtomicResponse, error) {
	if err := c.db.known(out.Epoch); err != nil {
		return nil, err
	}
	decided, versions := make([]store.StreamRef, len(out.Streams)), make([]uint64, len(out.Streams))
	for i, s := range out.Streams {
		decided[i], versions[i] = s.Stream, s.Version
	}
	same := name == out.Command && bytes.Equal(hash, out.RequestHash) && slices.Equal(decided, refs)
	if !same && !effect {
		return nil, cellatomic.ReusedID()
	}
	if replayed {
		if err := c.checkDeleted(ctx, decided...); err != nil {
			return nil, err
		}
	}
	resp := v.CommitAtomicResponse_builder{Replayed: replayed, Versions: versions, Rejection: out.Rejection, Token: c.token(out), Epoch: out.Epoch}.Build()
	if !same {
		resp.SetAdopted(cellatomic.Adopted(out.Command, decided, versions))
	}
	return resp, nil
}

// checkDeleted keeps a saved outcome from speaking for a stream that is gone.
// A deletion lasts, so that it can be read after the outcome.
func (c *cell) checkDeleted(ctx context.Context, refs ...store.StreamRef) error {
	for _, ref := range refs {
		var deleted bool
		err := c.db.pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3) WHERE "+c.db.inEpoch(),
			c.db.shard(ref), ref.Type, ref.ID).Scan(&deleted)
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
// commit and the end of its query period, so that a replay gives the same token
// and neither a restore nor the replay makes it valid again.
func (c *cell) token(out outcome) string {
	written := make([]commandtoken.Range, len(out.Streams))
	for i, s := range out.Streams {
		written[i] = commandtoken.Appended(s.Stream, s.Version, s.Events, c.position(c.db.shard(s.Stream), out.Epoch, s.Seq))
	}
	return c.tokens.Issue(out.Epoch, out.TokenExpires, written...)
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
	return v.LookupAtomicResponse_builder{Outcome: out}.Build(), nil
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
