// Package celltail follows operator and audited event streams.
package celltail

import (
	"context"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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

// capture reads the ends of the shards, and up to limit latest events for an
// operator. The Cell refuses it if it could not have issued one of the resume
// positions.
func (t *Tail) capture(ctx context.Context, limit uint32, resume []string) ([]*v.ClusterRecord, error) {
	records, err := t.readEnds(ctx, limit, resume)
	if err != nil {
		return nil, err
	}
	for _, cut := range t.cuts {
		if cut.GetEndPosition() == "" {
			continue
		}
		if j, err := t.log.ShardOf(cut.GetEndPosition()); err != nil || j != int(cut.GetShard()) {
			return nil, connect.NewError(connect.CodeDataLoss, "a shard ends at a position outside it")
		}
	}
	return records, nil
}

func (t *Tail) readEnds(ctx context.Context, limit uint32, resume []string) ([]*v.ClusterRecord, error) {
	if t.operator {
		out, err := t.cell.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: limit, ResumePositions: resume}.Build())
		if err != nil {
			return nil, err
		}
		t.cuts = out.GetCuts()
		return out.GetRecords(), nil
	}
	out, err := t.cell.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: resume}.Build())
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
	// The cursor is not signed. Only the storage can tell whether it issued a
	// key, and without a request for that shard nobody would ask it. So it sees
	// every position before the first event is sent.
	resume := make([]string, 0, len(t.positions))
	for _, j := range slices.Sorted(maps.Keys(t.positions)) {
		resume = append(resume, t.positions[j])
	}
	records, err := t.capture(ctx, limit, resume)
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
		r, err := Decode(rec)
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

// within reports whether next comes after the position after and not after end,
// all on the shard of end.
func (t *Tail) within(after, next, end string) bool {
	if cmp, ok := t.log.ComparePositions(next, end); !ok || cmp > 0 {
		return false
	}
	if after == "" {
		return true
	}
	cmp, ok := t.log.ComparePositions(after, next)
	return ok && cmp < 0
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
					r, err := Decode(rec)
					if err != nil {
						return err
					}
					if !t.within(t.positions[j], r.Position, cut.GetEndPosition()) {
						return connect.NewError(connect.CodeDataLoss, "an event is out of place in the log")
					}
					t.positions[j] = r.Position
					if err := send(r, t.Cursor()); err != nil {
						return err
					}
				}
				next := page.GetNextPosition()
				if page.GetDone() {
					next = cut.GetEndPosition()
				}
				if next == after || next != t.positions[j] && !t.within(t.positions[j], next, cut.GetEndPosition()) {
					return connect.NewError(connect.CodeDataLoss, "tail made no progress")
				}
				t.positions[j] = next
			}
		}
		if !engine.Sleep(ctx, 30*time.Millisecond) {
			return ctx.Err()
		}
		if _, err := t.capture(ctx, 0, nil); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Record returns a record with the identity and the shard of a position.
func Record(position string) (store.Record, error) {
	at, err := store.ParsePosition(position)
	if err != nil || at.Key == "" {
		return store.Record{}, connect.NewError(connect.CodeDataLoss, "invalid remote position")
	}
	return store.Record{Source: at.Source, Shard: at.Shard, Position: position}, nil
}

// Decode validates the position and stream type and unpacks a log entry.
func Decode(rec *v.ClusterRecord) (store.Record, error) {
	record, err := Record(rec.GetPosition())
	if err != nil {
		return store.Record{}, err
	}
	if !cellatomic.ValidName(rec.GetStreamType()) {
		return store.Record{}, connect.NewError(connect.CodeDataLoss, "invalid stream type")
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
		if _, err := store.ParsePosition(cb); err != nil {
			return store.Record{}, connect.NewError(connect.CodeDataLoss, "invalid caused_by position")
		}
		record.Metadata.CausedBy = cb
	}
	record.Case = rec.GetEvent().GetEventCase()
	record.Data = rec.GetEvent().GetData()
	return record, nil
}
