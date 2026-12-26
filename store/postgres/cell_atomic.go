package postgres

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"time"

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
		return nil, c.refusal(ctx, a.Writes)
	}
	return records, err
}

// refusal tells the streams that only an erasure keeps closed for now from the
// deleted ones, which an append refuses in the same way.
func (c *cell) refusal(ctx context.Context, writes []streamAppend) error {
	refs := make([]store.StreamRef, len(writes))
	for i, w := range writes {
		refs[i] = w.Stream
	}
	if err := c.checkDeleted(ctx, refs...); err != nil {
		return err
	}
	return cellatomic.Closing(refs[0])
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
	expires, err := cellatomic.OutcomeExpiry(f, c.db.now(), c.retention(f.GetEphemeralOutcome()))
	if err != nil {
		return c.refusedCommit(ctx, f, refs, err)
	}
	out := outcome{Key: key, Epoch: c.tokens.Epoch(), Command: f.GetCommand(), RequestHash: hash[:], Rejection: f.GetRejection()}
	out.Expires = storedTime(expires)
	out.TokenExpires = commandtoken.Expiry(c.db.recordedNow(), c.db.tokenLifetime)
	if f.HasEffect() {
		event, err := c.eventKey(f.GetEffect().GetPosition())
		if err != nil {
			return nil, c.refuse(ctx, err)
		}
		out.Source = &effectSource{Event: event, ProcessingID: f.GetEffect().GetProcessingId()}
	}
	if f.GetPrepared() && f.HasDecideBefore() {
		out.DecideBefore = f.GetDecideBefore().AsTime()
	}
	a := appendRequest{
		Outcome: &out, Prepared: f.GetPrepared(),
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
	if f.GetPrepared() {
		k := cellatomic.ProofKey(f, out.Epoch, refs)
		versions := make([]uint64, len(out.Streams))
		for i, s := range out.Streams {
			versions[i] = s.Version
		}
		a.proofKey = k[:]
		a.proof = cellatomic.Proof(k, versions, len(f.GetRejection()) > 0)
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
		if out, err = c.duplicateOutcome(ctx, err, key, f.GetPrepared() && f.HasDecideBefore()); err != nil {
			return nil, err
		}
	} else if err != nil && strings.Contains(err.Error(), claimedLate) {
		return nil, cellatomic.Unsettled()
	} else if err != nil && connect.CodeOf(err) != connect.CodeUnknown {
		return nil, err
	} else if err != nil && c.db.IsUniqueViolation(err) {
		return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return nil, storageError(err)
	}
	resp, err := c.atomicResponse(ctx, out, refs, f.GetCommand(), hash[:], f.HasEffect(), replayed, nil)
	if err == nil && replayed {
		err = c.hold(ctx, out, f)
	}
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// storedTime returns the first time from t that the database can store. pgx cuts
// off what is below a microsecond, and an outcome must not expire before the end
// of its request.
func storedTime(t time.Time) time.Time {
	if cut := t.Truncate(time.Microsecond); cut.Before(t) {
		return cut.Add(time.Microsecond)
	}
	return t
}

// hold keeps an outcome for the prepared request r that has found it
// (cellatomic.Held). It can have gone since it was read, and the command can
// have been decided again under the same key. Only the decision that was read is
// kept, because it is the one that the request is answered with.
func (c *cell) hold(ctx context.Context, o outcome, r cellatomic.PreparedWindow) error {
	until, later := cellatomic.Held(r, o.Expires)
	if !later {
		return nil
	}
	var end *time.Time
	if !until.IsZero() {
		if until = storedTime(until); !until.After(o.Expires) {
			return nil
		}
		end = &until
	}
	first, second := o.Streams[0], streamVersion{}
	if len(o.Streams) == 2 {
		second = o.Streams[1]
	}
	kept, err := c.db.pool.Exec(ctx, `UPDATE urdr_commands
 SET expires_at = CASE WHEN expires_at IS NULL OR $2::timestamptz IS NULL THEN NULL ELSE GREATEST(expires_at, $2) END
 WHERE key = $1 AND command = $3 AND request_hash = $4 AND epoch = $5 AND token_expires = $6
  AND version = $7 AND last_seq = $8 AND second_type = $9 AND second_id = $10 AND second_ver = $11 AND second_seq = $12 AND `+c.db.inEpoch(),
		o.Key, end, o.Command, o.RequestHash, o.Epoch, o.TokenExpires,
		first.Version, first.Seq, second.Stream.Type, second.Stream.ID, second.Version, second.Seq)
	if err != nil {
		return storageError(err)
	}
	if kept.RowsAffected() == 0 {
		return cellatomic.NotHeld()
	}
	return nil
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
	recall := func(o outcome) (*v.CommitAtomicResponse, error) {
		out, err := c.atomicResponse(ctx, o, refs, r.GetCommand(), hash[:], r.HasEffect(), true, r)
		if !r.HasEffect() && !o.Expires.IsZero() && !c.db.now().Before(o.Expires) && (cellatomic.IDReused(err) || !r.GetPrepared()) {
			// The command ID is free again. Only the request that has the
			// outcome still gets it.
			return nil, nil
		}
		if err == nil {
			err = c.hold(ctx, o, r)
		}
		if err != nil {
			return nil, err
		}
		return out, nil
	}
	key := decisionKey(cellatomic.Home(r, refs[0]), r.GetCommandId(), r.GetEphemeralOutcome())
	o, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return nil, storageError(err)
	}
	var prior error
	if found {
		out, err := recall(o)
		if out != nil || err != nil && !cellatomic.IsDeleted(err) && !cellatomic.IDReused(err) {
			return out, err
		}
		prior = err
	}
	if cellatomic.WantsProof(r) {
		if err := c.checkDeleted(ctx, refs...); err != nil {
			if !cellatomic.IsDeleted(err) {
				return nil, err
			}
			key := cellatomic.ProofKey(r, r.GetEpoch(), refs)
			var proof []byte
			if err := c.db.pool.QueryRow(ctx, "SELECT (SELECT proof FROM urdr_decision_proofs WHERE key=$1) WHERE "+c.db.inEpoch(), key[:]).Scan(&proof); err != nil {
				return nil, storageError(err)
			}
			if proof != nil {
				return nil, cellatomic.ConfirmErased(r, refs, proof)
			}
			if prior == nil {
				return nil, cellatomic.Deleted()
			}
		}
	}
	if prior != nil {
		return nil, prior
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

// duplicateOutcome returns the recorded outcome of a command from the error of
// its append. An append that could not read the outcome needs another query,
// and a restore can come before it.
func (c *cell) duplicateOutcome(ctx context.Context, duplicate error, key string, deadline bool) (outcome, error) {
	var taken *duplicateCommandError
	if errors.As(duplicate, &taken) {
		return taken.Outcome, nil
	}
	out, found, err := c.db.Outcome(ctx, key)
	if err != nil {
		return outcome{}, storageError(err)
	}
	if !found && deadline {
		return outcome{}, cellatomic.Unsettled()
	}
	if !found {
		return outcome{}, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
	}
	return out, nil
}

// atomicResponse answers a request on the streams with an outcome. It must be of
// that command, except for an effect, which can have another one.
func (c *cell) atomicResponse(ctx context.Context, out outcome, refs []store.StreamRef, name string, hash []byte, effect, replayed bool, lookup *v.LookupDecisionRequest) (*v.CommitAtomicResponse, error) {
	if err := c.db.known(out.Epoch); err != nil {
		return nil, err
	}
	if effect && len(out.Streams) == 0 {
		return nil, cellatomic.EffectSent()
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
			if cellatomic.IsDeleted(err) {
				return nil, cellatomic.Erased(lookup, out.Epoch, versions, len(out.Rejection) > 0)
			}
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
		err := c.db.pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3 AND state<>'closed') WHERE "+c.db.inEpoch(),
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
