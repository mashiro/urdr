package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"math"
	"time"

	"connectrpc.com/connect/v2"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func storageError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, store.ErrVersionConflict):
		return connect.NewError(connect.CodeAborted, "stream version changed")
	case errors.Is(err, store.ErrDeleted):
		return connect.NewError(connect.CodeFailedPrecondition, "stream deleted")
	default:
		return connect.NewError(connect.CodeUnavailable, "stream storage unavailable")
	}
}

func (c *cell) clusterRecord(rec store.Record) *v1.ClusterRecord {
	b := v1.ClusterRecord_builder{
		StreamType: rec.Stream.Type,
		StreamId:   rec.Stream.ID,
		Version:    rec.Version,
		Position:   store.ScopePosition(c.source, rec.Key().String()),
		Event:      v1.DecidedEvent_builder{EventCase: rec.Case, Data: rec.Data}.Build(),
	}
	if !rec.RecordedAt.IsZero() {
		b.RecordedMicros = rec.RecordedAt.UnixMicro()
	}
	b.Command = rec.Metadata.Command
	b.RunId = rec.Metadata.RunID
	b.CausedBy = rec.Metadata.CausedBy
	b.CorrelationId = rec.Metadata.CorrelationID
	b.Actor = rec.Metadata.Actor
	b.TraceParent = rec.TraceContext
	return b.Build()
}

func (c *cell) ReadHistory(ctx context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	after, through := r.GetAfterVersion(), r.GetThroughVersion()
	if !c.accepts(ref.Type, ref.ID) || after > math.MaxInt64 || through > math.MaxInt64 || through != 0 && after > through {
		return nil, invalidCellRequest()
	}
	var snapshot *v1.StreamSnapshot
	if name := r.GetSnapshotStateVersion(); name != "" && after == 0 {
		snap, ok, err := c.db.LoadSnapshot(ctx, ref, name, through)
		if err != nil {
			return nil, storageError(err)
		}
		if ok {
			snapshot = v1.StreamSnapshot_builder{StateVersion: name, Version: snap.Version, Data: snap.Data}.Build()
			after = snap.Version
		}
	}
	through, raw, err := c.db.ReadHistoryPage(ctx, ref, after, through, 256)
	if err != nil {
		return nil, storageError(err)
	}
	if r.GetThroughVersion() != 0 && r.GetThroughVersion() > through {
		return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
	}
	if after > through {
		return nil, invalidCellRequest()
	}
	if len(raw) < 256 && after+uint64(len(raw)) != through {
		return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
	}
	records := make([]*v1.ClusterRecord, 0, len(raw))
	for _, rec := range raw {
		records = append(records, c.clusterRecord(rec))
	}
	return v1.ReadHistoryResponse_builder{ThroughVersion: through, Records: records, Snapshot: snapshot}.Build(), nil
}

// ReadStreamPage returns a bounded page of one stream's history with full
// metadata, in ascending or reverse order.
func (c *cell) ReadStreamPage(ctx context.Context, r *v1.ReadStreamPageRequest) (*v1.ReadStreamPageResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	if !c.accepts(ref.Type, ref.ID) {
		return nil, invalidCellRequest()
	}
	after := r.GetAfterVersion()
	before := r.GetBeforeVersion()
	if after > math.MaxInt64 || before > math.MaxInt64 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
	}
	limit := 256
	if reqLimit := int(r.GetLimit()); reqLimit > 0 && reqLimit < limit {
		limit = reqLimit
	}
	var rng store.Range
	if r.GetReverse() {
		if after > 0 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
		}
		rng = store.Range{Before: before, Limit: limit + 1, Newest: true}
	} else {
		if before > 0 && after >= before {
			return v1.ReadStreamPageResponse_builder{}.Build(), nil
		}
		rng = store.Range{After: after, Before: before, Limit: limit + 1}
	}
	var raw []store.Record
	for rec, err := range c.db.Load(ctx, ref, rng) {
		if err != nil {
			return nil, storageError(err)
		}
		raw = append(raw, rec)
	}
	more := len(raw) > limit
	if more {
		raw = raw[:limit]
	}
	records := make([]*v1.ClusterRecord, 0, len(raw))
	for _, rec := range raw {
		records = append(records, c.clusterRecord(rec))
	}
	return v1.ReadStreamPageResponse_builder{Records: records, More: more}.Build(), nil
}

// CommitDecision atomically validates a decision and records its outcome.
func (c *cell) CommitDecision(ctx context.Context, r *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	if !c.accepts(ref.Type, ref.ID) {
		return nil, invalidCellRequest()
	}
	expected := r.GetExpectedVersion()
	if !validName(r.GetCommandId()) || !validName(r.GetCommand()) || len(r.GetEvents()) > 256 || expected > math.MaxInt64-uint64(len(r.GetEvents())) || len(r.GetRejection()) > 0 && len(r.GetEvents()) > 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid command decision")
	}
	hash := sha256.Sum256(r.GetPayload())
	key := decisionKey(ref, r.GetCommandId(), r.GetEphemeralOutcome())
	out := store.Outcome{Key: key, Command: r.GetCommand(), RequestHash: hash[:], Rejection: r.GetRejection(), Streams: []store.StreamVersion{{Stream: ref, Version: expected + uint64(len(r.GetEvents()))}}}
	write := store.Write{Stream: ref, Expected: expected}
	for _, event := range r.GetEvents() {
		if !validName(event.GetEventCase()) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "event case required")
		}
		write.Events = append(write.Events, store.NewEvent{Case: event.GetEventCase(), Data: event.GetData()})
	}
	db, source := c.db, c.source
	var err error
	c.purgeOutcomes(ctx)
	retention := c.retention(r.GetEphemeralOutcome())
	if len(out.Rejection) > 0 {
		err = db.Reject(ctx, out, out.Streams, retention)
	} else {
		_, _, cerr := store.PositionSource(r.GetCausedBy())
		if cerr != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid caused_by position")
		}
		meta := store.Metadata{
			Command: r.GetCommand(),
			RunID:   r.GetRunId(),
			Origin: store.Origin{
				CausedBy:      r.GetCausedBy(),
				CorrelationID: r.GetCorrelationId(),
				Actor:         r.GetActor(),
			},
		}
		var snapshots []store.SnapshotWrite
		if r.HasSnapshot() && len(write.Events) > 0 {
			snap := r.GetSnapshot()
			if snap.GetStateVersion() == "" || snap.GetVersion() != expected+uint64(len(write.Events)) {
				return nil, connect.NewError(connect.CodeInvalidArgument, "invalid snapshot")
			}
			snapshots = []store.SnapshotWrite{{
				Stream:       ref,
				StateVersion: snap.GetStateVersion(),
				Snapshot:     store.Snapshot{Version: snap.GetVersion(), Data: snap.GetData()},
			}}
		}
		var records []store.Record
		records, err = db.Append(ctx, store.Append{Writes: []store.Write{write}, Snapshots: snapshots, Outcome: &out, Retention: retention, Metadata: meta, TraceContext: r.GetTraceParent()}, nil)
		if len(records) > 0 {
			last := records[len(records)-1]
			out.Token = last.Key().String()

		}
	}
	replayed := errors.Is(err, store.ErrDuplicateCommand)
	if replayed {
		var taken *store.DuplicateCommandError
		if errors.As(err, &taken) {
			out = taken.Outcome
		} else {
			var ok bool
			out, ok, err = db.Outcome(ctx, key, retention)
			if err != nil || !ok {
				return nil, connect.NewError(connect.CodeUnavailable, "command outcome unavailable")
			}
		}
		return recorded(ref, source, out, r.GetCommand(), hash[:])
	} else if err != nil {
		return nil, storageError(err)
	}
	return v1.CommitDecisionResponse_builder{Replayed: replayed, Version: out.Streams[0].Version, Token: store.ScopeOutcome(source, out.Token), Rejection: out.Rejection}.Build(), nil
}

func (c *cell) retention(ephemeral bool) time.Duration {
	if ephemeral {
		return time.Hour
	}
	return c.db.OutcomeRetention()
}

// decisionKey scopes a command ID to both parts of the logical stream.
// Hash the components together to keep even the largest key indexable.
func decisionKey(ref store.StreamRef, id string, ephemeral bool) string {
	hash := sha256.Sum256([]byte(ref.Type + "\x00" + ref.ID + "\x00" + id))
	prefix := "c."
	if ephemeral {
		prefix = "g."
	}
	return prefix + base64.RawURLEncoding.EncodeToString(hash[:])
}

func recorded(ref store.StreamRef, source string, out store.Outcome, command string, hash []byte) (*v1.CommitDecisionResponse, error) {
	if out.Command != command || !bytes.Equal(out.RequestHash, hash) || len(out.Streams) != 1 || out.Streams[0].Stream != ref {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID already used with another request")
	}
	return v1.CommitDecisionResponse_builder{Replayed: true, Version: out.Streams[0].Version, Token: store.ScopeOutcome(source, out.Token), Rejection: out.Rejection}.Build(), nil
}

// LookupDecision recovers an acknowledged or ambiguous commit before the
// application reloads its external input or makes a new decision.
func (c *cell) LookupDecision(ctx context.Context, r *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	if !c.accepts(ref.Type, ref.ID) {
		return nil, invalidCellRequest()
	}
	if !validName(r.GetCommandId()) || !validName(r.GetCommand()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command and command ID required")
	}
	key := decisionKey(ref, r.GetCommandId(), r.GetEphemeralOutcome())
	out, exists, err := c.db.Outcome(ctx, key, c.retention(r.GetEphemeralOutcome()))
	if err != nil {
		return nil, storageError(err)
	}
	if !exists {
		resp := &v1.LookupDecisionResponse{}
		if r.HasHistoryAfterVersion() {
			h, err := c.ReadHistory(ctx, v1.ReadHistoryRequest_builder{StreamType: ref.Type, StreamId: ref.ID, AfterVersion: r.GetHistoryAfterVersion(), SnapshotStateVersion: r.GetSnapshotStateVersion()}.Build())
			if err != nil {
				return nil, err
			}
			resp.SetHistory(h)
		}
		return resp, nil
	}
	hash := sha256.Sum256(r.GetPayload())
	result, err := recorded(ref, c.source, out, r.GetCommand(), hash[:])
	if err != nil {
		return nil, err
	}
	return v1.LookupDecisionResponse_builder{Outcome: result}.Build(), nil
}
