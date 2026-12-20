// Package celltail follows operator and audited event streams.
package celltail

import (
	"context"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// Reader includes the operations needed for watches and subscriptions.
type Reader interface {
	PositionInfo() *v.PositionInfo
	Shards() int
	ComparePositions(string, string) (int, bool)
	ReadLatest(context.Context, *v.ReadLatestRequest) (*v.ReadLatestResponse, error)
	CaptureReplay(context.Context, *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error)
	ReadReplay(context.Context, *v.ReadReplayRequest) (*v.ReadReplayResponse, error)
}

// New constructs a watch over all shards or the specified subset.
func New(c Reader, operator bool, shards []uint32) *Tail {
	return &Tail{cell: c, operator: operator, shards: shards}
}

// Tail follows a set of shard cuts. Operator watches can inspect an
// unaudited log. EventService always captures and reads through replay.
type Tail struct {
	cell      Reader
	log       logposition.Log
	operator  bool
	source    string
	positions map[int]string
	shards    []uint32
	cuts      []*v.ReplayCut
}

func (t *Tail) Cursor() string {
	return t.log.Cursor(t.positions)
}

func (t *Tail) capture(ctx context.Context, limit uint32) ([]*v.ClusterRecord, error) {
	if t.operator {
		out, err := t.cell.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: limit}.Build())
		if err != nil {
			return nil, err
		}
		t.cuts = out.GetCuts()
		return out.GetRecords(), nil
	}
	out, err := t.cell.CaptureReplay(ctx, &v.CaptureReplayRequest{})
	if err != nil {
		return nil, err
	}
	t.cuts = out.GetCuts()
	return nil, nil
}

func (t *Tail) Open(ctx context.Context, cursor string, limit uint32) ([]store.Record, error) {
	log, err := logposition.Parse(t.cell.PositionInfo())
	if err != nil {
		return nil, err
	}
	t.log = log
	t.source = t.cell.PositionInfo().GetSource()
	t.positions = map[int]string{}
	for _, shard := range t.shards {
		if int(shard) >= t.cell.Shards() {
			return nil, connect.NewError(connect.CodeInvalidArgument, "shard out of range")
		}
	}
	if cursor != "" {
		t.positions, err = t.log.DecodeCursor(cursor)
		if err != nil {
			return nil, err
		}
		limit = 0
	}
	records, err := t.capture(ctx, limit)
	if err != nil {
		return nil, err
	}
	heads := make(map[int]string, len(t.cuts))
	for _, cut := range t.cuts {
		if cut.GetEndPosition() != "" {
			heads[int(cut.GetShard())] = cut.GetEndPosition()
		}
	}
	for j, pos := range t.positions {
		if cmp, ok := t.cell.ComparePositions(pos, heads[j]); !ok || cmp > 0 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "cursor outside log")
		}
	}
	if t.operator && cursor == "" {
		t.positions = heads
	}
	var out []store.Record
	for _, rec := range records {
		r, err := Decode(rec, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (t *Tail) page(ctx context.Context, req *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	if !t.operator {
		return t.cell.ReadReplay(ctx, req)
	}
	out, err := t.cell.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: req}.Build())
	if err != nil {
		return nil, err
	}
	return out.GetPage(), nil
}

func (t *Tail) Follow(ctx context.Context, send func(store.Record, string) error) error {
	for ctx.Err() == nil {
		for _, cut := range t.cuts {
			j := int(cut.GetShard())
			if len(t.shards) > 0 && !slices.Contains(t.shards, uint32(j)) {
				continue
			}
			for t.positions[j] != cut.GetEndPosition() {
				after := t.positions[j]
				page, err := t.page(ctx, v.ReadReplayRequest_builder{Source: t.source, Shard: int32(j), AfterPosition: after, EndPosition: cut.GetEndPosition(), Limit: 256}.Build())
				if err != nil {
					return err
				}
				for _, rec := range page.GetRecords() {
					r, err := Decode(rec, nil)
					if err != nil {
						return err
					}
					t.positions[j] = rec.GetPosition()
					if err := send(r, t.Cursor()); err != nil {
						return err
					}
				}
				next := page.GetNextPosition()
				if page.GetDone() {
					next = cut.GetEndPosition()
				}
				if next == "" || next == after {
					return connect.NewError(connect.CodeDataLoss, "tail made no progress")
				}
				t.positions[j] = next
			}
		}
		if !engine.Sleep(ctx, 30*time.Millisecond) {
			return ctx.Err()
		}
		if _, err := t.capture(ctx, 0); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Record retains the entire scoped identity for nonnumeric remote positions.
func Record(token string) (store.Record, error) {
	source, pos, err := store.PositionSource(token)
	if err != nil || pos == "" {
		return store.Record{}, connect.NewError(connect.CodeDataLoss, "invalid remote position")
	}
	if len(pos) == 15 && strings.HasPrefix(pos, "v1") && token == store.ScopePosition(source, pos) {
		return store.Record{Source: source, RemotePosition: token, Shard: int16(pos[2])}, nil
	}
	key, err := store.ParseEventKey(pos)
	if err != nil {
		return store.Record{}, err
	}
	return store.Record{Source: source, Shard: key.Shard, Seq: key.Seq}, nil
}

// Decode validates the position and stream type and unpacks a log entry.
func Decode(rec *v.ClusterRecord, allowedTypes []string) (store.Record, error) {
	record, err := Record(rec.GetPosition())
	if err != nil {
		return store.Record{}, err
	}
	if len(allowedTypes) > 0 && !slices.Contains(allowedTypes, rec.GetStreamType()) {
		return store.Record{}, connect.NewError(connect.CodeDataLoss, "unknown stream type")
	}
	record.Stream = store.StreamRef{ID: rec.GetStreamId(), Type: rec.GetStreamType()}
	record.Version = rec.GetVersion()
	record.RecordedAt = time.UnixMicro(rec.GetRecordedMicros())
	record.Metadata.Command = rec.GetCommand()
	record.Metadata.RunID = rec.GetRunId()
	record.Metadata.CorrelationID = rec.GetCorrelationId()
	record.Metadata.Actor = rec.GetActor()
	record.TraceContext = rec.GetTraceParent()
	if cb := rec.GetCausedBy(); cb != "" {
		_, _, err := store.PositionSource(cb)
		if err != nil {
			return store.Record{}, connect.NewError(connect.CodeDataLoss, "invalid caused_by position")
		}
		record.Metadata.CausedBy = cb
	}
	record.Case = rec.GetEvent().GetEventCase()
	record.Data = rec.GetEvent().GetData()
	return record, nil
}
