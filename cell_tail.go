package urdr

import (
	"context"
	"slices"

	"github.com/mashiro/urdr/internal/logposition"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// cellTail follows a set of shard cuts. Operator watches can inspect an
// unaudited log. EventService always captures and reads through replay.
type cellTail struct {
	cell      Cell
	log       logposition.Log
	operator  bool
	source    string
	positions map[int]string
	shards    []uint32
	cuts      []*v.ReplayCut
}

func (t *cellTail) cursor() string {
	return t.log.Cursor(t.positions)
}

func (t *cellTail) capture(ctx context.Context, limit uint32) ([]*v.ClusterRecord, error) {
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

func (t *cellTail) open(ctx context.Context, cursor string, limit uint32) ([]store.Record, error) {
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
		r, err := decodeClusterRecord(rec, nil)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (t *cellTail) page(ctx context.Context, req *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	if !t.operator {
		return t.cell.ReadReplay(ctx, req)
	}
	out, err := t.cell.ReadLatest(ctx, v.ReadLatestRequest_builder{Page: req}.Build())
	if err != nil {
		return nil, err
	}
	return out.GetPage(), nil
}

func (t *cellTail) follow(ctx context.Context, send func(store.Record, string) error) error {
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
					r, err := decodeClusterRecord(rec, nil)
					if err != nil {
						return err
					}
					t.positions[j] = rec.GetPosition()
					if err := send(r, t.cursor()); err != nil {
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
		if !remotePause(ctx) {
			return ctx.Err()
		}
		if _, err := t.capture(ctx, 0); err != nil {
			return err
		}
	}
	return ctx.Err()
}
