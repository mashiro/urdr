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
	cluster  store.Cluster
	registry *Registry

	headsMu    sync.RWMutex
	knownHeads map[sourceShard]uint64

	warnMu     sync.Mutex
	lastWarnAt map[string]time.Time
}

// NewService uses the domain and stream type enrolled on the cluster.
func NewService(c store.Cluster, r *Registry) *Service {
	return &Service{
		cluster:    c,
		registry:   r,
		knownHeads: map[sourceShard]uint64{},
		lastWarnAt: map[string]time.Time{},
	}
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

// ReadHistory returns at most 256 records through a fixed version.
func (s *Service) ReadHistory(ctx context.Context, r *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	ref, source, db, err := s.owner(r.GetStreamType(), r.GetStreamId())
	if err != nil {
		return nil, err
	}
	through := r.GetThroughVersion()
	if r.GetAfterVersion() > math.MaxInt64 || through > math.MaxInt64 || (through > 0 && r.GetAfterVersion() > through) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
	}
	type historyPageReader interface {
		ReadHistoryPage(ctx context.Context, stream store.StreamRef, after, through uint64, limit int) (uint64, []store.Record, error)
	}
	var raw []store.Record
	if reader, ok := db.(historyPageReader); ok {
		through, raw, err = reader.ReadHistoryPage(ctx, ref, r.GetAfterVersion(), through, 256)
		if err != nil {
			return nil, storageError(err)
		}
		if through > math.MaxInt64 || r.GetAfterVersion() > through {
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
		if through > math.MaxInt64 || r.GetAfterVersion() > through {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
		}
		if through > r.GetAfterVersion() {
			for rec, err := range db.Load(ctx, ref, store.Range{After: r.GetAfterVersion(), Before: through + 1, Limit: 256, DataOnly: true}) {
				if err != nil {
					return nil, storageError(err)
				}
				raw = append(raw, rec)
			}
		}
	}
	out := v1.ReadHistoryResponse_builder{ThroughVersion: through}.Build()
	if through == r.GetAfterVersion() {
		return out, nil
	}
	if len(raw) == 0 {
		return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
	}
	records := make([]*v1.ClusterRecord, 0, len(raw))
	for _, rec := range raw {
		records = append(records, v1.ClusterRecord_builder{StreamType: ref.Type, StreamId: ref.ID, Version: rec.Version, Position: store.ScopePosition(cmp.Or(rec.Source, source), rec.Key().String()), Event: v1.DecidedEvent_builder{EventCase: rec.Case, Data: rec.Data}.Build()}.Build())
	}
	out.SetRecords(records)
	return out, nil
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
	key := decisionKey(ref.ID, r.GetCommandId())
	out := store.Outcome{Key: key, Command: r.GetCommand(), RequestHash: hash[:], Rejection: r.GetRejection(), Streams: []store.StreamVersion{{Stream: ref, Version: expected + uint64(len(r.GetEvents()))}}}
	write := store.Write{Stream: ref, Expected: expected}
	for _, event := range r.GetEvents() {
		if event.GetEventCase() == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, "event case required")
		}
		write.Events = append(write.Events, store.NewEvent{Case: event.GetEventCase(), Data: event.GetData()})
	}
	if len(out.Rejection) > 0 {
		err = db.Reject(ctx, out, out.Streams, 0)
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
		var records []store.Record
		records, err = db.Append(ctx, store.Append{Writes: []store.Write{write}, Outcome: &out, Metadata: meta, TraceContext: r.GetTraceParent()}, nil)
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
			out, ok, err = db.Outcome(ctx, key, 0)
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

func decisionKey(stream, id string) string {
	enc := base64.RawURLEncoding
	return enc.EncodeToString([]byte(stream)) + "." + enc.EncodeToString([]byte(id))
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
	key := decisionKey(ref.ID, r.GetCommandId())
	type fencedOutcomeReader interface {
		OutcomeFor(ctx context.Context, stream store.StreamRef, key string, retention time.Duration) (store.Outcome, bool, error)
	}
	var out store.Outcome
	var exists bool
	if reader, ok := db.(fencedOutcomeReader); ok {
		out, exists, err = reader.OutcomeFor(ctx, ref, key, 0)
	} else {
		out, exists, err = db.Outcome(ctx, key, 0)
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
