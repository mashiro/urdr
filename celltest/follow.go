package celltest

import (
	"context"
	"errors"
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// watched calls each before a tail reads the ends of the shards.
type watched struct {
	urdr.Cell
	each func()
}

func (w watched) CaptureReplay(ctx context.Context, r *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error) {
	w.each()
	return w.Cell.CaptureReplay(ctx, r)
}

func (w watched) ReadLatest(ctx context.Context, r *v.ReadLatestRequest) (*v.ReadLatestResponse, error) {
	if !r.HasPage() {
		w.each()
	}
	return w.Cell.ReadLatest(ctx, r)
}

// checkFollowDeleted deletes the stream with the last event of a shard while a
// tail waits after it. The shard still ends there, so the tail must go on.
func checkFollowDeleted(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	log, err := logposition.Parse(c.PositionInfo())
	if err != nil {
		t.Fatal(err)
	}
	w := newWriter(t, c)
	stop := errors.New("the next event")
	for _, operator := range []bool{false, true} {
		gone, next := "gone", "next"
		if operator {
			gone, next = "gone-operator", "next-operator"
		}
		w.commit(writes{gone, 2})
		records := positions(w.records(gone))
		shard, err := log.ShardOf(records[0])
		if err != nil {
			t.Fatal(err)
		}
		deleted, captures := false, 0
		tail := celltail.New(watched{c, func() {
			if !deleted {
				return
			}
			if captures++; captures == 3 {
				w.commit(writes{next, 1})
			}
		}}, operator, nil)
		if _, err := tail.Open(ctx, log.Cursor(map[int]string{shard: records[0]}), 0); err != nil {
			t.Fatal(err)
		}
		cursor := ""
		err = tail.Follow(ctx, func(rec store.Record, at string) error {
			switch {
			case rec.Stream.ID == next:
				return stop
			case rec.Position == records[1]:
				if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: gone}.Build()); err != nil {
					return err
				}
				deleted, cursor = true, at
			}
			return nil
		})
		if !errors.Is(err, stop) || captures < 3 {
			t.Errorf("operator %v: %v after %d reads of the ends, want the next event", operator, err, captures)
		}
		if _, err := celltail.New(c, operator, nil).Open(ctx, cursor, 0); err != nil {
			t.Errorf("operator %v: a cursor at a deleted event: %v", operator, err)
		}
	}
}
