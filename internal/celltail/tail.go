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
	// ends has the last position of each shard with events.
	ends map[int]string
}

func (t *Tail) Cursor() string {
	return t.log.Cursor(t.positions)
}

// capture reads the ends of the shards, and up to limit latest events for an
// operator. The Cell refuses it if it could not have issued one of the resume
// positions.
func (t *Tail) capture(ctx context.Context, limit uint32, resume []string) ([]*v.ClusterRecord, error) {
	var records []*v.ClusterRecord
	var cuts []*v.ReplayCut
	if t.operator {
		out, err := t.cell.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: limit, ResumePositions: resume}.Build())
		if err != nil {
			return nil, err
		}
		records, cuts = out.GetRecords(), out.GetCuts()
	} else {
		out, err := t.cell.CaptureReplay(ctx, v.CaptureReplayRequest_builder{ResumePositions: resume}.Build())
		if err != nil {
			return nil, err
		}
		cuts = out.GetCuts()
	}
	var err error
	t.ends, err = Ends(t.log, cuts)
	return records, err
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
		if cellatomic.IsCursorRestored(err) {
			// Only a process of the current epoch can tell that the cursor is
			// from before a restore. To an older one a new cursor looks the
			// same, and the Cell refuses this call.
			if _, err := t.capture(ctx, 0, nil); err != nil {
				return nil, err
			}
		}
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
	if !t.reached() {
		return nil, connect.NewError(connect.CodeInvalidArgument, "cursor outside log")
	}
	if t.operator && cursor == "" {
		t.positions = maps.Clone(t.ends)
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

// reached reports whether the log still has the place of every position, also on
// the shards that the subscription leaves out. A shard keeps its last position
// when streams are deleted, so its end never goes back or away.
func (t *Tail) reached() bool {
	for j, pos := range t.positions {
		if cmp, ok := t.log.ComparePositions(pos, t.ends[j]); !ok || cmp > 0 {
			return false
		}
	}
	return true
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

// Follow sends the events after the positions of the tail, and new ones as they
// come, until ctx ends. It fails with DataLoss when a shard no longer reaches the
// position of the tail, before it sends anything that it finds afterwards.
func (t *Tail) Follow(ctx context.Context, send func(store.Record, string) error) error {
	for ctx.Err() == nil {
		for _, j := range slices.Sorted(maps.Keys(t.ends)) {
			end := t.ends[j]
			if len(t.shards) > 0 && !slices.Contains(t.shards, uint32(j)) {
				continue
			}
			for t.positions[j] != end {
				after := t.positions[j]
				page, err := t.page(ctx, v.ReadReplayRequest_builder{Source: t.source, Shard: int32(j), AfterPosition: after, EndPosition: end, Limit: 256}.Build())
				if err != nil {
					return err
				}
				next, err := Next(t.log, after, end, page)
				if err != nil {
					return err
				}
				for _, rec := range page.GetRecords() {
					r, err := Decode(rec)
					if err != nil {
						return err
					}
					t.positions[j] = r.Position
					if err := send(r, t.Cursor()); err != nil {
						return err
					}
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
		if !t.reached() {
			return connect.NewError(connect.CodeDataLoss, "the log ends before an event that it had")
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
