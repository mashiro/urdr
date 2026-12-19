// Package cluster serves generic stream storage over Connect.
package cluster

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"math"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

type sourceShard struct {
	source string
	shard  int16
}

// Service routes opaque stream records to their fenced owners.
type Service struct {
	cluster     store.Cluster
	registry    *Registry
	retention   time.Duration
	maxGrantAge time.Duration

	headsMu    sync.RWMutex
	knownHeads map[sourceShard]uint64

	warnMu     sync.Mutex
	lastWarnAt map[string]time.Time
}

const defaultMaxGrantAge = 5 * time.Minute

// ServiceOption configures a Service.
type ServiceOption func(*Service)

// WithOutcomeRetention sets how long command outcomes remain eligible for
// duplicate replay before expiration (0 keeps explicit outcomes permanently).
func WithOutcomeRetention(d time.Duration) ServiceOption {
	return func(s *Service) { s.retention = d }
}

// WithMaxGrantAge bounds how long one delivery grant can be renewed before
// RenewGrant rejects it with Aborted (default 5m; 0 disables the cap).
func WithMaxGrantAge(d time.Duration) ServiceOption {
	return func(s *Service) {
		if d >= 0 {
			s.maxGrantAge = d
		}
	}
}

// NewService uses the domain and stream type enrolled on the cluster.
func NewService(c store.Cluster, r *Registry, opts ...ServiceOption) *Service {
	s := &Service{
		cluster:     c,
		registry:    r,
		maxGrantAge: defaultMaxGrantAge,
		knownHeads:  map[sourceShard]uint64{},
		lastWarnAt:  map[string]time.Time{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func (s *Service) recordHead(source string, shard int16, seq uint64) {
	if source == "" || seq == 0 {
		return
	}
	k := sourceShard{source: source, shard: shard}
	s.headsMu.RLock()
	cur := s.knownHeads[k]
	s.headsMu.RUnlock()
	if cur >= seq {
		return
	}
	s.headsMu.Lock()
	if s.knownHeads[k] < seq {
		s.knownHeads[k] = seq
	}
	s.headsMu.Unlock()
}

func (s *Service) knownHead(source string, shard int16) uint64 {
	s.headsMu.RLock()
	seq := s.knownHeads[sourceShard{source: source, shard: shard}]
	s.headsMu.RUnlock()
	return seq
}

const probeWarnInterval = 30 * time.Second

func (s *Service) shouldWarnProbe(source string) bool {
	now := time.Now()
	s.warnMu.Lock()
	defer s.warnMu.Unlock()
	if last, ok := s.lastWarnAt[source]; ok && now.Sub(last) < probeWarnInterval {
		return false
	}
	s.lastWarnAt[source] = now
	return true
}

func (s *Service) clearProbeWarn(source string) {
	s.warnMu.Lock()
	delete(s.lastWarnAt, source)
	s.warnMu.Unlock()
}

func (s *Service) owner(typ, id string) (store.StreamRef, string, store.Store, error) {
	ref := store.StreamRef{Type: s.cluster.StreamType(), ID: id}
	if typ != "" && typ != ref.Type {
		return ref, "", nil, connect.NewError(connect.CodeInvalidArgument, "wrong stream type")
	}
	if id == "" {
		return ref, "", nil, connect.NewError(connect.CodeInvalidArgument, "stream ID required")
	}
	source, db, err := s.cluster.Owner(ref)
	if err != nil {
		return ref, "", nil, connect.NewError(connect.CodeUnavailable, "stream owner unavailable")
	}
	return ref, source, db, nil
}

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

func clusterRecordFromStore(ref store.StreamRef, source string, rec store.Record, full bool) *v1.ClusterRecord {
	b := v1.ClusterRecord_builder{
		StreamType: ref.Type,
		StreamId:   ref.ID,
		Version:    rec.Version,
		Position:   store.ScopePosition(cmp.Or(rec.Source, source), rec.Key().String()),
		Event:      v1.DecidedEvent_builder{EventCase: rec.Case, Data: rec.Data}.Build(),
	}
	if full {
		b.RecordedMicros = rec.RecordedAt.UnixMicro()
		b.Command = rec.Metadata.Command
		b.RunId = rec.Metadata.RunID
		b.CausedBy = rec.Metadata.CausedBy.String()
		b.CorrelationId = rec.Metadata.CorrelationID
		b.Actor = rec.Metadata.Actor
		b.TraceParent = rec.TraceContext
	}
	return b.Build()
}

// ReadHistory returns at most 256 records through a fixed version.
func (s *Service) ReadHistory(ctx context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	ref, source, db, err := s.owner(r.GetStreamType(), r.GetStreamId())
	if err != nil {
		return nil, err
	}
	through := r.GetThroughVersion()
	after := r.GetAfterVersion()
	if after > math.MaxInt64 || through > math.MaxInt64 || (through > 0 && after > through) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
	}
	type historyPageReader interface {
		ReadHistoryPage(ctx context.Context, stream store.StreamRef, after, through uint64, limit int) (uint64, []store.Record, error)
	}
	if after == 0 && r.GetSnapshotStateVersion() != "" {
		snap, ok, err := db.LoadSnapshot(ctx, ref, r.GetSnapshotStateVersion(), through)
		if err != nil {
			return nil, storageError(err)
		}
		if ok {
			snapMsg := v1.StreamSnapshot_builder{
				StateVersion: r.GetSnapshotStateVersion(),
				Version:      snap.Version,
				Data:         snap.Data,
			}.Build()
			if through > 0 && snap.Version == through {
				return v1.ReadHistoryResponse_builder{
					ThroughVersion: through,
					Snapshot:       snapMsg,
				}.Build(), nil
			}
			var resolved uint64
			var tail []store.Record
			if reader, ok := db.(historyPageReader); ok {
				resolved, tail, err = reader.ReadHistoryPage(ctx, ref, snap.Version, through, 256)
				if err != nil {
					return nil, storageError(err)
				}
			} else {
				resolved = through
				if resolved == 0 {
					for rec, err := range db.Load(ctx, ref, store.Range{Newest: true, Limit: 1, DataOnly: true}) {
						if err != nil {
							return nil, storageError(err)
						}
						resolved = rec.Version
					}
				}
				if resolved > snap.Version {
					for rec, err := range db.Load(ctx, ref, store.Range{After: snap.Version, Before: resolved + 1, Limit: 256, DataOnly: true}) {
						if err != nil {
							return nil, storageError(err)
						}
						tail = append(tail, rec)
					}
				}
			}
			if resolved >= snap.Version {
				if through > 0 && resolved > snap.Version && (len(tail) == 0 || (len(tail) < 256 && tail[len(tail)-1].Version < through)) {
					return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
				}
				out := v1.ReadHistoryResponse_builder{
					ThroughVersion: resolved,
					Snapshot:       snapMsg,
				}.Build()
				if len(tail) > 0 {
					records := make([]*v1.ClusterRecord, 0, len(tail))
					for _, rec := range tail {
						records = append(records, clusterRecordFromStore(ref, source, rec, false))
					}
					out.SetRecords(records)
				}
				return out, nil
			}
		}
	}
	var raw []store.Record
	if reader, ok := db.(historyPageReader); ok {
		through, raw, err = reader.ReadHistoryPage(ctx, ref, after, through, 256)
		if err != nil {
			return nil, storageError(err)
		}
		if through > math.MaxInt64 || after > through {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
		}
	} else {
		if through == 0 {
			for rec, err := range db.Load(ctx, ref, store.Range{Newest: true, Limit: 1, DataOnly: true}) {
				if err != nil {
					return nil, storageError(err)
				}
				through = rec.Version
			}
		}
		if through > math.MaxInt64 || after > through {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
		}
		if through > after {
			for rec, err := range db.Load(ctx, ref, store.Range{After: after, Before: through + 1, Limit: 256, DataOnly: true}) {
				if err != nil {
					return nil, storageError(err)
				}
				raw = append(raw, rec)
			}
		}
	}
	out := v1.ReadHistoryResponse_builder{ThroughVersion: through}.Build()
	if through == after {
		return out, nil
	}
	if len(raw) == 0 {
		return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
	}
	records := make([]*v1.ClusterRecord, 0, len(raw))
	for _, rec := range raw {
		records = append(records, clusterRecordFromStore(ref, source, rec, false))
	}
	out.SetRecords(records)
	return out, nil
}

// ReadStreamPage returns a bounded page of one stream's history with full
// metadata, in ascending or reverse order.
func (s *Service) ReadStreamPage(ctx context.Context, r *v1.ReadStreamPageRequest) (*v1.ReadStreamPageResponse, error) {
	ref, source, db, err := s.owner(r.GetStreamType(), r.GetStreamId())
	if err != nil {
		return nil, err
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
	for rec, err := range db.Load(ctx, ref, rng) {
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
		records = append(records, clusterRecordFromStore(ref, source, rec, true))
	}
	return v1.ReadStreamPageResponse_builder{Records: records, More: more}.Build(), nil
}

// CommitDecision atomically validates a decision and records its outcome.
func (s *Service) CommitDecision(ctx context.Context, r *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	ref, source, db, err := s.owner(r.GetStreamType(), r.GetStreamId())
	if err != nil {
		return nil, err
	}
	expected := r.GetExpectedVersion()
	if r.GetCommandId() == "" || r.GetCommand() == "" || expected > math.MaxInt64-uint64(len(r.GetEvents())) || len(r.GetRejection()) > 0 && len(r.GetEvents()) > 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid command decision")
	}
	hash := sha256.Sum256(r.GetPayload())
	key := decisionKey(ref.ID, r.GetCommandId(), r.GetEphemeralOutcome())
	out := store.Outcome{Key: key, Command: r.GetCommand(), RequestHash: hash[:], Rejection: r.GetRejection(), Streams: []store.StreamVersion{{Stream: ref, Version: expected + uint64(len(r.GetEvents()))}}}
	write := store.Write{Stream: ref, Expected: expected}
	for _, event := range r.GetEvents() {
		if event.GetEventCase() == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, "event case required")
		}
		write.Events = append(write.Events, store.NewEvent{Case: event.GetEventCase(), Data: event.GetData()})
	}
	if len(out.Rejection) > 0 {
		err = db.Reject(ctx, out, out.Streams, s.retention)
	} else {
		causedBy, cerr := store.ParseEventKey(r.GetCausedBy())
		if cerr != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid caused_by event key")
		}
		meta := store.Metadata{
			Command: r.GetCommand(),
			RunID:   r.GetRunId(),
			Origin: store.Origin{
				CausedBy:      causedBy,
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
		records, err = db.Append(ctx, store.Append{Writes: []store.Write{write}, Snapshots: snapshots, Outcome: &out, Retention: s.retention, Metadata: meta, TraceContext: r.GetTraceParent()}, nil)
		if len(records) > 0 {
			last := records[len(records)-1]
			out.Token = last.Key().String()
			s.recordHead(source, last.Shard, last.Seq)
		}
	}
	replayed := errors.Is(err, store.ErrDuplicateCommand)
	if replayed {
		var taken *store.DuplicateCommandError
		if errors.As(err, &taken) {
			out = taken.Outcome
		} else {
			var ok bool
			out, ok, err = db.Outcome(ctx, key, s.retention)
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

const ephemeralKeyPrefix = "g."

func decisionKey(stream, id string, ephemeral bool) string {
	enc := base64.RawURLEncoding
	key := enc.EncodeToString([]byte(stream)) + "." + enc.EncodeToString([]byte(id))
	// Non-empty base64url stream IDs are always >= 2 chars, so "g." is disjoint
	// from explicit keys and lets the server prune unreplayable generated outcomes.
	if ephemeral {
		return ephemeralKeyPrefix + key
	}
	return key
}

func recorded(ref store.StreamRef, source string, out store.Outcome, command string, hash []byte) (*v1.CommitDecisionResponse, error) {
	if out.Command != command || !bytes.Equal(out.RequestHash, hash) || len(out.Streams) != 1 || out.Streams[0].Stream != ref {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command ID already used with another request")
	}
	return v1.CommitDecisionResponse_builder{Replayed: true, Version: out.Streams[0].Version, Token: store.ScopeOutcome(source, out.Token), Rejection: out.Rejection}.Build(), nil
}

// LookupDecision recovers an acknowledged or ambiguous commit before the
// application reloads its external input or makes a new decision.
func (s *Service) LookupDecision(ctx context.Context, r *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	ref, source, db, err := s.owner(r.GetStreamType(), r.GetStreamId())
	if err != nil {
		return nil, err
	}
	if r.GetCommandId() == "" || r.GetCommand() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "command and command ID required")
	}
	key := decisionKey(ref.ID, r.GetCommandId(), r.GetEphemeralOutcome())
	type fencedOutcomeReader interface {
		OutcomeFor(ctx context.Context, stream store.StreamRef, key string, retention time.Duration) (store.Outcome, bool, error)
	}
	var out store.Outcome
	var exists bool
	if reader, ok := db.(fencedOutcomeReader); ok {
		out, exists, err = reader.OutcomeFor(ctx, ref, key, s.retention)
	} else {
		out, exists, err = db.Outcome(ctx, key, s.retention)
	}
	if err != nil {
		return nil, storageError(err)
	}
	if !exists {
		return v1.LookupDecisionResponse_builder{}.Build(), nil
	}
	hash := sha256.Sum256(r.GetPayload())
	result, err := recorded(ref, source, out, r.GetCommand(), hash[:])
	if err != nil {
		return nil, err
	}
	return v1.LookupDecisionResponse_builder{Outcome: result}.Build(), nil
}
