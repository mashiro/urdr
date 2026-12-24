package urdr_test

import (
	"context"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// sparseReplay is a Cell with pages of two events on shard 1, whose keys have
// gaps and different lengths. A test damages one answer.
type sparseReplay struct {
	urdr.Cell
	records []*v1.ClusterRecord
	cuts    func(*v1.CaptureReplayResponse)
	page    func(*v1.ReadReplayResponse)
	pages   int
}

func (*sparseReplay) PositionInfo() *v1.PositionInfo {
	return logposition.New("src1", 3, logposition.Started("first")).PositionInfo()
}

func sparseAt(key string) string {
	return store.Position{Source: "src1", Epoch: "first", Shard: 1, Key: key}.String()
}

func (s *sparseReplay) CaptureReplay(context.Context, *v1.CaptureReplayRequest) (*v1.CaptureReplayResponse, error) {
	end := s.records[len(s.records)-1].GetPosition()
	out := v1.CaptureReplayResponse_builder{Cuts: []*v1.ReplayCut{v1.ReplayCut_builder{Source: "src1", Shard: 1, EndPosition: end}.Build()}}.Build()
	if s.cuts != nil {
		s.cuts(out)
	}
	return out, nil
}

func (s *sparseReplay) ReadReplay(_ context.Context, r *v1.ReadReplayRequest) (*v1.ReadReplayResponse, error) {
	first := 1 + slices.IndexFunc(s.records, func(rec *v1.ClusterRecord) bool { return rec.GetPosition() == r.GetAfterPosition() })
	page, next := s.records[first:min(first+2, len(s.records))], r.GetEndPosition()
	if len(page) > 0 {
		next = page[len(page)-1].GetPosition()
	}
	out := v1.ReadReplayResponse_builder{Records: page, NextPosition: next, Done: next == r.GetEndPosition()}.Build()
	if s.pages++; s.pages == 2 && s.page != nil {
		s.page(out)
	}
	if s.pages > 10 {
		return nil, connect.NewError(connect.CodeInternal, "the replay does not end")
	}
	return out, nil
}

// A replay builds a read model. A Cell that repeats events, leaves some out or
// never ends must not look like a complete log.
func TestReplayNoticesPositionsOutOfPlace(t *testing.T) {
	t.Parallel()
	keys := []string{"a", "a\x00", "b", "bbbbbbbb", "c", "d"}
	next := func(pos string) func(*v1.ReadReplayResponse) {
		return func(out *v1.ReadReplayResponse) { out.SetNextPosition(pos) }
	}
	record := func(i int, pos string) func(*v1.ReadReplayResponse) {
		return func(out *v1.ReadReplayResponse) {
			rec := mustTaskRecord(t, pos, 1, "x")
			out.SetRecords(slices.Replace(slices.Clone(out.GetRecords()), i, i+1, rec))
		}
	}
	cut := func(pos string) func(*v1.CaptureReplayResponse) {
		return func(out *v1.CaptureReplayResponse) { out.GetCuts()[0].SetEndPosition(pos) }
	}
	other := store.Position{Source: "src1", Epoch: "first", Shard: 2, Key: "bbbbbbbb"}.String()
	foreign := store.Position{Source: "another", Epoch: "first", Shard: 1, Key: "bbbbbbbb"}.String()
	removed := store.Position{Source: "src1", Epoch: "removed", Shard: 1, Key: "bbbbbbbb"}.String()
	for name, tc := range map[string]struct {
		cell sparseReplay
		want int // The events of the pages before the damage.
	}{
		"undamaged":                     {sparseReplay{}, len(keys)},
		"next goes back":                {sparseReplay{page: next(sparseAt("a"))}, 2},
		"next stays":                    {sparseReplay{page: next(sparseAt("a\x00"))}, 2},
		"no next":                       {sparseReplay{page: next("")}, 2},
		"next before the last event":    {sparseReplay{page: next(sparseAt("b"))}, 2},
		"next after the end":            {sparseReplay{page: next(sparseAt("e"))}, 2},
		"next on another shard":         {sparseReplay{page: next(other)}, 2},
		"next of another source":        {sparseReplay{page: next(foreign)}, 2},
		"done before the end":           {sparseReplay{page: func(out *v1.ReadReplayResponse) { out.SetDone(true) }}, 2},
		"an event from before the page": {sparseReplay{page: record(0, sparseAt("a"))}, 2},
		"an event twice":                {sparseReplay{page: record(1, sparseAt("b"))}, 2},
		"an event after the end":        {sparseReplay{page: record(1, sparseAt("e"))}, 2},
		"an event on another shard":     {sparseReplay{page: record(1, other)}, 2},
		"an event of another source":    {sparseReplay{page: record(1, foreign)}, 2},
		"next of a removed event":       {sparseReplay{page: next(removed)}, 2},
		"a removed event":               {sparseReplay{page: record(1, removed)}, 2},
		"an end of a removed event":     {sparseReplay{cuts: cut(removed)}, 0},
		"an end on another shard":       {sparseReplay{cuts: cut(other)}, 0},
		"an end of another source":      {sparseReplay{cuts: cut(foreign)}, 0},
		"a shard twice": {sparseReplay{cuts: func(out *v1.CaptureReplayResponse) {
			out.SetCuts(append(out.GetCuts(), out.GetCuts()[0]))
		}}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cell := &tc.cell
			for i, key := range keys {
				cell.records = append(cell.records, mustTaskRecord(t, sparseAt(key), uint64(i+1), key))
			}
			stream := urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(cell), "task")
			var got []string
			err := stream.Replay(t.Context(), func(_ context.Context, d urdr.Delivery[*task.TaskEvent]) error {
				got = append(got, d.Position)
				return nil
			})
			if want := tc.want == len(keys); want != (err == nil) || err != nil && connect.CodeOf(err) != connect.CodeDataLoss {
				t.Errorf("Replay = %v, want an error DataLoss: %v", err, !want)
			}
			if len(got) != tc.want {
				t.Errorf("replayed %d events, want %d: %q", len(got), tc.want, got)
			}
		})
	}
}
