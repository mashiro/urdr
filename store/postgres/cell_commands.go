package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"math"
	"time"

	"connectrpc.com/connect/v2"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

func storageError(err error) error {
	switch err = fenced(err); {
	case err == nil:
		return nil
	case cellatomic.IsRestored(err):
		return err
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.Is(err, errVersionConflict):
		return connect.NewError(connect.CodeAborted, "stream version changed")
	case errors.Is(err, errDeleted):
		return cellatomic.Deleted()
	default:
		return connect.NewError(connect.CodeUnavailable, "stream storage unavailable")
	}
}

func (c *cell) clusterRecord(rec event) *v1.ClusterRecord {
	b := v1.ClusterRecord_builder{
		StreamType: rec.Stream.Type,
		StreamId:   rec.Stream.ID,
		Version:    rec.Version,
		Position:   c.position(int16(rec.Shard), rec.Epoch, rec.Seq),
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
	if !cellatomic.ValidStream(ref.Type, ref.ID) || after > math.MaxInt64 || through > math.MaxInt64 || through != 0 && after > through {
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
	return v1.ReadHistoryResponse_builder{ThroughVersion: through, Records: cellatomic.Page(records), Snapshot: snapshot}.Build(), nil
}

// ReadStreamPage returns a bounded page of one stream's history with full
// metadata, in ascending or reverse order.
func (c *cell) ReadStreamPage(ctx context.Context, r *v1.ReadStreamPageRequest) (*v1.ReadStreamPageResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	if !cellatomic.ValidStream(ref.Type, ref.ID) {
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
		rng = store.Range{After: after, Before: before, Limit: limit + 1}
	}
	var raw []event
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
	page := cellatomic.Page(records)
	return v1.ReadStreamPageResponse_builder{Records: page, More: more || len(page) < len(records)}.Build(), nil
}

// Identity names the log and epoch that the Cell was opened on.
func (c *cell) Identity(ctx context.Context, _ *v1.IdentityRequest) (*v1.IdentityResponse, error) {
	if err := c.inEpoch(ctx); err != nil {
		return nil, err
	}
	return cellatomic.Identity(c.source, c.tokens.Epoch(), c.db.OutcomeRetention(), c.db.now()), nil
}

// CommitDecision atomically validates a decision and records its outcome.
func (c *cell) CommitDecision(ctx context.Context, r *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	out, err := c.CommitAtomic(ctx, v1.CommitAtomicRequest_builder{Decisions: []*v1.CommitDecisionRequest{r}}.Build())
	if err != nil {
		return nil, err
	}
	return oneDecision(out), nil
}

func oneDecision(out *v1.CommitAtomicResponse) *v1.CommitDecisionResponse {
	return v1.CommitDecisionResponse_builder{Version: out.GetVersions()[0], Token: out.GetToken(), Rejection: out.GetRejection(), Replayed: out.GetReplayed(), Epoch: out.GetEpoch()}.Build()
}

func (c *cell) retention(ephemeral bool) time.Duration {
	if ephemeral && (c.db.retention == 0 || c.db.retention > time.Hour) {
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

// LookupDecision recovers an acknowledged or ambiguous commit before the
// application reloads its external input or makes a new decision.
func (c *cell) LookupDecision(ctx context.Context, r *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	ref := store.StreamRef{Type: r.GetStreamType(), ID: r.GetStreamId()}
	if !cellatomic.ValidStream(ref.Type, ref.ID) {
		return nil, invalidCellRequest()
	}
	if !validName(r.GetCommandId()) || !validName(r.GetCommand()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command and command ID required")
	}
	if err := cellatomic.CheckSource(r, c.source); err != nil {
		return nil, err
	}
	out, err := c.lookup(ctx, r, []store.StreamRef{ref})
	if err != nil {
		return nil, err
	}
	if out != nil {
		return v1.LookupDecisionResponse_builder{Outcome: oneDecision(out)}.Build(), nil
	}
	resp := v1.LookupDecisionResponse_builder{UndecidedCommandId: cellatomic.Undecided(r)}.Build()
	if r.HasHistoryAfterVersion() {
		h, err := c.ReadHistory(ctx, v1.ReadHistoryRequest_builder{StreamType: ref.Type, StreamId: ref.ID, AfterVersion: r.GetHistoryAfterVersion(), SnapshotStateVersion: r.GetSnapshotStateVersion()}.Build())
		if err != nil {
			return nil, err
		}
		resp.SetHistory(h)
	}
	return resp, nil
}
